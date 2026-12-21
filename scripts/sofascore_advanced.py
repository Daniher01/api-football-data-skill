#!/usr/bin/env python3
"""Zero-dependency offline adapter enriching Silver rows with Sofascore Nivel 1 advanced stats.

Reads `raw/_sofascore_advanced/season=YYYY/league=<af_id>_<slug>/advanced.json`
produced by `fetch_sofascore_advanced.py` and maps each player-team-season record
to the corresponding API-Football `(player_id, team_id, season)` key.

Design principles:
  - Season-gated (`allowed_seasons`): only complete phases (e.g. `{2026}`) are
    injected so partial in-progress phases never pollute cohort percentiles.
  - Denominator consistency: every per-90 metric is divided by Sofascore's own
    tracked minutes for competitions where that specific metric is non-null.
  - Strict NULL preservation: missing metrics remain `None`, never coerced to 0.
  - Zero impact on similarity dimensions (consumed only by Silver/Gold radar & percentiles).
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections import defaultdict
from pathlib import Path
from typing import Any

ADVANCED_SILVER_COLUMNS: tuple[str, ...] = (
    "xg_p90_advanced",
    "xa_p90_advanced",
    "xg_xa_p90_advanced",
    "big_chances_created_p90_advanced",
    "big_chances_missed_p90_advanced",
    "accurate_long_balls_p90_advanced",
    "accurate_long_balls_pct_advanced",
    "accurate_crosses_p90_advanced",
    "accurate_crosses_pct_advanced",
    "aerial_duels_won_p90_advanced",
    "aerial_duels_won_pct_advanced",
    "ground_duels_won_p90_advanced",
    "ground_duels_won_pct_advanced",
    "touches_p90_advanced",
)

_COUNT_METRIC_FIELDS: tuple[tuple[str, str], ...] = (
    ("expectedGoals", "xg_p90_advanced"),
    ("expectedAssists", "xa_p90_advanced"),
    ("bigChancesCreated", "big_chances_created_p90_advanced"),
    ("bigChancesMissed", "big_chances_missed_p90_advanced"),
    ("accurateLongBalls", "accurate_long_balls_p90_advanced"),
    ("accurateCrosses", "accurate_crosses_p90_advanced"),
    ("aerialDuelsWon", "aerial_duels_won_p90_advanced"),
    ("groundDuelsWon", "ground_duels_won_p90_advanced"),
    ("touches", "touches_p90_advanced"),
)

_PCT_METRIC_FIELDS: tuple[tuple[str, str], ...] = (
    ("accurateLongBallsPercentage", "accurate_long_balls_pct_advanced"),
    ("accurateCrossesPercentage", "accurate_crosses_pct_advanced"),
    ("aerialDuelsWonPercentage", "aerial_duels_won_pct_advanced"),
    ("groundDuelsWonPercentage", "ground_duels_won_pct_advanced"),
)

_CLUB_STOPWORDS = frozenset(
    {
        "fc",
        "cf",
        "cd",
        "ca",
        "cs",
        "csd",
        "sc",
        "ac",
        "sd",
        "ud",
        "rc",
        "rcd",
        "as",
        "us",
        "ss",
        "ssc",
        "sv",
        "tsv",
        "vfl",
        "vfb",
        "fsv",
        "rb",
        "sk",
        "fk",
        "bk",
        "if",
        "ik",
        "nk",
        "gnk",
        "hnk",
        "afc",
        "club",
        "deportivo",
        "atletico",
        "sporting",
        "sportivo",
        "futbol",
        "football",
        "soccer",
        "united",
        "city",
        "calcio",
        "de",
        "del",
        "la",
        "el",
        "los",
        "las",
        "da",
        "do",
        "dos",
        "san",
        "saint",
        "st",
        "real",
    }
)


def _norm(text: str | None) -> str:
    if not text:
        return ""
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    cleaned = re.sub(r"[^a-z0-9\s]", " ", ascii_only.lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def _club_core(text: str | None) -> str:
    tokens = [t for t in _norm(text).split() if t not in _CLUB_STOPWORDS and not t.isdigit()]
    return " ".join(tokens) if tokens else _norm(text)


def _to_float(val: Any) -> float | None:
    if val is None or val == "" or isinstance(val, bool):
        return None
    try:
        f = float(val)
        return f if f == f else None  # reject NaN
    except (TypeError, ValueError):
        return None


def _parse_initial_name(raw_name: str | None) -> tuple[str, str] | None:
    """If name looks like 'J. Trafford' or 'M. Caicedo', return ('j', 'trafford')."""
    if not raw_name:
        return None
    m = re.match(r"^\s*([A-Za-zÀ-ÿ])\.?\s+(.+?)\s*$", raw_name)
    if not m:
        return None
    first = _norm(m.group(1))
    rest = _norm(m.group(2))
    if len(first) == 1 and rest:
        return first, rest
    return None


def _resolve_team_id(
    sf_team_name: str,
    sf_team_slug: str,
    league_teams: dict[int, str],
) -> int | None:
    if not league_teams:
        return None

    sf_norm = _norm(sf_team_name)
    sf_slug_norm = _norm(sf_team_slug.replace("-", " "))
    sf_core = _club_core(sf_team_name)

    # 1. Exact normalized match
    for tid, af_name in league_teams.items():
        af_norm = _norm(af_name)
        if af_norm and (af_norm == sf_norm or af_norm == sf_slug_norm):
            return tid

    # 2. Exact core-name match (stopwords stripped)
    core_matches = [
        tid for tid, af_name in league_teams.items() if _club_core(af_name) == sf_core and sf_core
    ]
    if len(core_matches) == 1:
        return core_matches[0]

    # 3. Substring / token overlap (unique best match with Jaccard >= 0.45)
    sf_tokens = set(sf_core.split())
    if not sf_tokens:
        return None
    best_tid: int | None = None
    best_score = 0.0
    second_score = 0.0
    for tid, af_name in league_teams.items():
        af_core = _club_core(af_name)
        af_tokens = set(af_core.split())
        if not af_tokens:
            continue
        inter = len(sf_tokens & af_tokens)
        if inter == 0:
            continue
        union = len(sf_tokens | af_tokens)
        score = inter / union
        # Bonus if one core string contains the other cleanly
        if len(sf_core) >= 4 and len(af_core) >= 4 and (sf_core in af_core or af_core in sf_core):
            score = max(score, 0.75)
        if score > best_score:
            second_score = best_score
            best_score = score
            best_tid = tid
        elif score > second_score:
            second_score = score

    if best_tid is not None and best_score >= 0.45 and (best_score - second_score) >= 0.15:
        return best_tid
    return None


def _build_player_variants(
    player_name: str,
    firstname: str,
    lastname: str,
) -> tuple[set[str], tuple[str, str] | None, set[str]]:
    """Return (exact_norms, initial_surname_pair, all_tokens) for an API-Football player."""
    exact: set[str] = set()
    p_norm = _norm(player_name)
    f_norm = _norm(firstname)
    l_norm = _norm(lastname)

    if p_norm:
        exact.add(p_norm)
    if f_norm and l_norm:
        exact.add(f"{f_norm} {l_norm}")
        # First token of firstname + first token of lastname (handles middle names)
        f_first = f_norm.split()[0]
        l_first = l_norm.split()[0]
        exact.add(f"{f_first} {l_first}")
        exact.add(f"{f_first} {l_norm}")

    init_pair = _parse_initial_name(player_name)
    if init_pair is None and f_norm and l_norm:
        init_pair = (f_norm[0], l_norm)

    all_tokens: set[str] = set()
    for s in exact:
        all_tokens.update(s.split())
    return exact, init_pair, all_tokens


def _resolve_player_on_team(
    sf_name: str,
    sf_slug: str,
    team_players: list[tuple[int, set[str], tuple[str, str] | None, set[str]]],
) -> int | None:
    if not team_players:
        return None

    sf_norm = _norm(sf_name)
    sf_slug_norm = _norm(sf_slug.replace("-", " "))
    sf_tokens = [t for t in sf_norm.split() if t]
    sf_token_set = set(sf_tokens)
    sf_init = sf_tokens[0][0] if sf_tokens else ""
    sf_last = sf_tokens[-1] if sf_tokens else ""

    # 1. Exact normalized match against any AF name variant
    exact_hits = [
        pid
        for pid, exact, _, _ in team_players
        if (sf_norm in exact) or (sf_slug_norm and sf_slug_norm in exact)
    ]
    if len(exact_hits) == 1:
        return exact_hits[0]

    # 2. Initial + surname match (e.g. AF="J. Trafford" vs SF="James Trafford")
    init_hits: list[int] = []
    for pid, _, init_pair, all_tokens in team_players:
        if not init_pair or not sf_init:
            continue
        af_init, af_rest = init_pair
        if af_init != sf_init:
            continue
        af_rest_tokens = set(af_rest.split())
        if af_rest == sf_last or (af_rest_tokens and af_rest_tokens.issubset(sf_token_set)):
            init_hits.append(pid)
    if len(init_hits) == 1:
        return init_hits[0]

    # 3. Multi-token overlap (at least 2 matching tokens, unique best)
    if len(sf_token_set) >= 2:
        best_pid: int | None = None
        best_overlap = 0
        tied = False
        for pid, _, _, all_tokens in team_players:
            overlap = len(sf_token_set & all_tokens)
            if overlap >= 2:
                if overlap > best_overlap:
                    best_overlap = overlap
                    best_pid = pid
                    tied = False
                elif overlap == best_overlap:
                    tied = True
        if best_pid is not None and not tied:
            return best_pid

    # 4. Single-name / nickname exact token match (e.g. Brazilian players: "Raphinha", "Estêvão")
    if len(sf_tokens) == 1 and len(sf_norm) >= 4:
        nick_hits = [
            pid for pid, exact, _, all_tokens in team_players if sf_norm in exact or sf_norm in all_tokens
        ]
        if len(nick_hits) == 1:
            return nick_hits[0]

    return None


def load_sofascore_advanced_index(
    raw_dir: Path,
    comp_rows_by_player: dict[int, list[dict[str, Any]]],
    *,
    allowed_seasons: set[int] | None = None,
) -> tuple[dict[tuple[int, int, int], dict[str, float | None]], dict[str, Any]]:
    """Load Sofascore Nivel 1 JSONs and map them to API-Football `(player_id, team_id, season)` keys.

    Returns `(advanced_by_record, stats_summary)`.
    """
    adv_root = raw_dir / "_sofascore_advanced"
    stats: dict[str, Any] = {
        "files_read": 0,
        "raw_records": 0,
        "matched_records": 0,
        "unmatched_records": 0,
        "enriched_player_seasons": 0,
        "xg_enriched_rows": 0,
        "seasons_applied": sorted(allowed_seasons) if allowed_seasons else [],
    }
    if not adv_root.is_dir():
        return {}, stats

    # Discover candidate advanced.json files filtered by allowed_seasons
    candidate_files: list[tuple[int, Path]] = []
    for season_dir in sorted(adv_root.glob("season=*")):
        if not season_dir.is_dir():
            continue
        tail = season_dir.name[len("season=") :]
        if not tail.isdigit():
            continue
        season_val = int(tail)
        if allowed_seasons is not None and season_val not in allowed_seasons:
            continue
        for adv_file in sorted(season_dir.glob("league=*/advanced.json")):
            if adv_file.is_file():
                candidate_files.append((season_val, adv_file))

    if not candidate_files:
        return {}, stats

    target_seasons = {s for s, _ in candidate_files}
    stats["seasons_applied"] = sorted(target_seasons)

    # Build lightweight lookup indices from API-Football competition rows for target_seasons only
    teams_by_league_season: dict[tuple[int, int], dict[int, str]] = defaultdict(dict)
    team_players_raw: dict[tuple[int, int], dict[int, tuple[str, str, str]]] = defaultdict(dict)
    league_exact_name_index: dict[tuple[int, int, str], set[tuple[int, int]]] = defaultdict(set)

    for pid, rows in comp_rows_by_player.items():
        for r in rows:
            s = r.get("season_identity")
            if s not in target_seasons:
                continue
            tid = r.get("team_id_identity")
            lid = r.get("league_id_identity")
            if tid is None:
                continue
            tname = str(r.get("team_name_identity") or "")
            pname = str(r.get("player_name_identity") or "")
            fname = str(r.get("firstname_identity") or "")
            lname = str(r.get("lastname_identity") or "")
            if lid is not None and tname:
                teams_by_league_season[(s, lid)][tid] = tname
            if pid not in team_players_raw[(s, tid)]:
                team_players_raw[(s, tid)][pid] = (pname, fname, lname)
            if lid is not None:
                exact_norms, _, _ = _build_player_variants(pname, fname, lname)
                for n in exact_norms:
                    league_exact_name_index[(s, lid, n)].add((pid, tid))

    # Precompute player name variants per (season, team_id)
    team_players_index: dict[
        tuple[int, int], list[tuple[int, set[str], tuple[str, str] | None, set[str]]]
    ] = {}
    for key, pmap in team_players_raw.items():
        team_players_index[key] = [
            (pid, *_build_player_variants(pname, fname, lname))
            for pid, (pname, fname, lname) in pmap.items()
        ]

    # Accumulator per (player_id, team_id, season):
    # count_acc[metric_col] = [sum_val, tracked_minutes]
    # pct_acc[metric_col] = [weighted_pct_sum, tracked_minutes]
    # xg_xa_acc = [xg_plus_xa_sum, tracked_minutes] (only rows where BOTH xG and xA are non-null)
    acc: dict[tuple[int, int, int], dict[str, list[float]]] = defaultdict(dict)
    seen_league_entries: set[tuple[int, int, int, int]] = set()

    for season_val, adv_file in candidate_files:
        try:
            payload = json.loads(adv_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if payload.get("status") != "ok":
            continue
        records = payload.get("records") or []
        if not records:
            continue

        af_league_id = int(payload["af_league_id"])
        stats["files_read"] += 1
        league_teams = teams_by_league_season.get((season_val, af_league_id), {})
        team_cache: dict[int, int | None] = {}

        for rec in records:
            mins = _to_float(rec.get("minutesPlayed"))
            if mins is None or mins <= 0.0:
                continue
            stats["raw_records"] += 1

            sf_player = rec.get("player") or {}
            sf_team = rec.get("team") or {}
            sf_pname = str(sf_player.get("name") or "")
            sf_pslug = str(sf_player.get("slug") or "")
            sf_tid = sf_team.get("id")
            sf_tname = str(sf_team.get("name") or "")
            sf_tslug = str(sf_team.get("slug") or "")

            matched_tid: int | None = None
            if sf_tid is not None:
                if sf_tid not in team_cache:
                    team_cache[sf_tid] = _resolve_team_id(sf_tname, sf_tslug, league_teams)
                matched_tid = team_cache[sf_tid]

            matched_pid: int | None = None
            if matched_tid is not None:
                matched_pid = _resolve_player_on_team(
                    sf_pname,
                    sf_pslug,
                    team_players_index.get((season_val, matched_tid), []),
                )

            # Fallback: unique exact player name in (season, af_league_id)
            if matched_pid is None:
                sf_pnorm = _norm(sf_pname)
                candidates = league_exact_name_index.get((season_val, af_league_id, sf_pnorm))
                if candidates and len(candidates) == 1:
                    matched_pid, matched_tid = next(iter(candidates))

            if matched_pid is None or matched_tid is None:
                stats["unmatched_records"] += 1
                continue

            dedup_key = (matched_pid, matched_tid, season_val, af_league_id)
            if dedup_key in seen_league_entries:
                continue
            seen_league_entries.add(dedup_key)
            stats["matched_records"] += 1

            rec_key = (matched_pid, matched_tid, season_val)
            bucket = acc[rec_key]

            for sf_field, out_col in _COUNT_METRIC_FIELDS:
                val = _to_float(rec.get(sf_field))
                if val is not None:
                    pair = bucket.get(out_col)
                    if pair is None:
                        bucket[out_col] = [val, mins]
                    else:
                        pair[0] += val
                        pair[1] += mins

            xg_val = _to_float(rec.get("expectedGoals"))
            xa_val = _to_float(rec.get("expectedAssists"))
            if xg_val is not None and xa_val is not None:
                pair = bucket.get("xg_xa_p90_advanced")
                if pair is None:
                    bucket["xg_xa_p90_advanced"] = [xg_val + xa_val, mins]
                else:
                    pair[0] += xg_val + xa_val
                    pair[1] += mins

            for sf_field, out_col in _PCT_METRIC_FIELDS:
                val = _to_float(rec.get(sf_field))
                if val is not None:
                    pair = bucket.get(out_col)
                    if pair is None:
                        bucket[out_col] = [val * mins, mins]
                    else:
                        pair[0] += val * mins
                        pair[1] += mins

    # Finalize per-90 and weighted percentage values
    result: dict[tuple[int, int, int], dict[str, float | None]] = {}
    pct_col_set = {col for _, col in _PCT_METRIC_FIELDS}

    for rec_key, bucket in acc.items():
        row_out: dict[str, float | None] = {}
        for col in ADVANCED_SILVER_COLUMNS:
            pair = bucket.get(col)
            if pair is None or pair[1] <= 0.0:
                row_out[col] = None
            elif col in pct_col_set:
                row_out[col] = round(pair[0] / pair[1], 1)
            else:
                row_out[col] = round((pair[0] / pair[1]) * 90.0, 2)
        result[rec_key] = row_out
        if row_out.get("xg_p90_advanced") is not None:
            stats["xg_enriched_rows"] += 1

    stats["enriched_player_seasons"] = len(result)
    return result, stats
