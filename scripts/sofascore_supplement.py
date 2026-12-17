#!/usr/bin/env python3
"""Zero-dependency offline adapter merging complementary Sofascore Bronze JSONs into Silver.

Reads `raw/_sofascore/season=YYYY/league=<af_id>_<slug>/statistics.json` produced by
`fetch_sofascore_supplement.py` and injects normalized competition rows ONLY for
(af_league_id, season) pairs where API-Football has sparse coverage (< 50 rows).

Deterministic reserved ID ranges (never collide with API-Football IDs):
  - New clubs not matched in API-Football Bronze:   9_000_000 + sofascore_team_id
  - New players not matched in API-Football Bronze: 90_000_000 + sofascore_player_id
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

RESERVED_CLUB_ID_OFFSET = 9_000_000
RESERVED_PLAYER_ID_OFFSET = 90_000_000
SPARSE_LEAGUE_THRESHOLD = 50

_POS_CODE_TO_CANONICAL: dict[str, str] = {
    "G": "Goalkeeper",
    "D": "Defender",
    "M": "Midfielder",
    "F": "Attacker",
}

_CLUB_STOPWORDS = frozenset(
    {
        "fc",
        "cf",
        "cd",
        "ca",
        "cs",
        "csd",
        "mc",
        "sc",
        "ac",
        "sd",
        "ud",
        "uy",
        "f",
        "c",
        "sp",
        "club",
        "academia",
        "deportivo",
        "atletico",
        "sporting",
        "sportivo",
        "futbol",
        "football",
        "united",
        "argentino",
        "de",
        "del",
        "la",
        "el",
        "los",
        "las",
        "san",
    }
)

# Explicit country-scoped alias normalizations (sofascore_norm -> api_football_norm)
_CLUB_ALIASES_BY_COUNTRY: dict[tuple[str, str], str] = {
    ("uruguay", "club atletico penarol"): "penarol",
    ("uruguay", "liverpool uy"): "liverpool montevideo",
    ("uruguay", "montevideo city torque"): "atletico torque",
    ("uruguay", "montevideo wanderers"): "wanderers",
    ("uruguay", "juventud de las piedras"): "juventud",
    ("uruguay", "ca cerro"): "cerro",
    ("venezuela", "caracas f c"): "caracas fc",
    ("venezuela", "academia puerto cabello"): "puerto cabello",
    ("paraguay", "libertad"): "libertad asuncion",
    ("paraguay", "sportivo san lorenzo"): "club sp san lorenzo",
    ("argentina", "club atletico colon"): "colon santa fe",
    ("argentina", "gimnasia y esgrima de jujuy"): "gimnasia jujuy",
    ("argentina", "gimnasia y tiro de salta"): "gimnasia y tiro",
    ("argentina", "central norte de salta"): "central norte",
    ("argentina", "san martin de san juan"): "san martin s j",
    ("argentina", "estudiantes de buenos aires"): "ca estudiantes",
    ("argentina", "agropecuario argentino"): "agropecuario",
    ("panama", "veraguas united fc"): "veraguas",
    ("guatemala", "csd municipal"): "municipal",
    ("guatemala", "csd xelaju mc"): "xelaju",
}

_SOUTH_AMERICA_COUNTRIES = frozenset(
    {
        "argentina",
        "uruguay",
        "paraguay",
        "venezuela",
        "colombia",
        "chile",
        "ecuador",
        "peru",
        "bolivia",
        "brazil",
    }
)


def _norm(text: str | None) -> str:
    if not text:
        return ""
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    cleaned = re.sub(r"[^a-z0-9\s]", " ", ascii_only.lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def _club_core_norm(text: str | None) -> str:
    tokens = [t for t in _norm(text).split() if t not in _CLUB_STOPWORDS]
    return " ".join(tokens) if tokens else _norm(text)


def _name_tokens(text: str | None) -> list[str]:
    return [t for t in _norm(text).split() if t]


def _is_initial_name(raw_name: str | None) -> bool:
    if not raw_name:
        return False
    return bool(re.match(r"^[A-Za-zÀ-ÿ]\.\s+\S+", raw_name.strip()))


def _to_int(val: Any, default: int = 0) -> int:
    if val is None or val == "" or isinstance(val, bool):
        return default
    try:
        return int(round(float(val)))
    except (TypeError, ValueError):
        return default


def _to_float(val: Any) -> float | None:
    if val is None or val == "" or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _derive_attempts(success: int, pct: float | None) -> int:
    if success <= 0 or pct is None or pct <= 0:
        return success
    est = int(round(success / (pct / 100.0)))
    return max(success, est)


def _compute_age_for_season(birth_date_str: str | None, season: int) -> int | None:
    if not birth_date_str or len(birth_date_str) < 10:
        return None
    try:
        bdate = date.fromisoformat(birth_date_str[:10])
    except ValueError:
        return None
    ref = date(season, 7, 1)
    years = ref.year - bdate.year - ((ref.month, ref.day) < (bdate.month, bdate.day))
    return years if 14 <= years <= 55 else None


def _build_bronze_indexes(
    existing_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Index existing API-Football Bronze rows for deterministic club & player resolution."""
    clubs_by_league: dict[tuple[int, str], tuple[int, str]] = {}
    clubs_core_by_league: dict[tuple[int, str], tuple[int, str]] = {}
    clubs_by_country: dict[tuple[str, str], tuple[int, str]] = {}
    clubs_core_by_country: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
    seen_club_core_country: set[tuple[str, str, int]] = set()
    clubs_global: dict[str, list[tuple[int, str]]] = defaultdict(list)
    seen_club_global: set[tuple[str, int]] = set()

    player_meta: dict[int, dict[str, Any]] = {}
    players_by_team_exact: dict[tuple[int, str], set[int]] = defaultdict(set)
    players_by_team_fl: dict[tuple[int, str, str], set[int]] = defaultdict(set)
    players_by_team_init: dict[tuple[int, str, str], set[int]] = defaultdict(set)

    players_by_country_exact: dict[tuple[str, str], set[int]] = defaultdict(set)
    players_by_country_fl: dict[tuple[str, str, str], set[int]] = defaultdict(set)
    players_by_country_init: dict[tuple[str, str, str], set[int]] = defaultdict(set)

    players_sa_exact: dict[str, set[int]] = defaultdict(set)
    players_sa_fl: dict[tuple[str, str], set[int]] = defaultdict(set)
    players_sa_init: dict[tuple[str, str], set[int]] = defaultdict(set)

    players_global_exact: dict[str, set[int]] = defaultdict(set)

    for row in existing_rows:
        tid = row.get("team_id_identity")
        tname = row.get("team_name_identity") or ""
        lid = row.get("league_id_identity")
        country = _norm(row.get("league_country_identity"))

        if tid is not None and tname:
            tnorm = _norm(tname)
            tcore = _club_core_norm(tname)
            if lid is not None:
                clubs_by_league.setdefault((int(lid), tnorm), (int(tid), tname))
                if tcore:
                    clubs_core_by_league.setdefault((int(lid), tcore), (int(tid), tname))
            if country:
                clubs_by_country.setdefault((country, tnorm), (int(tid), tname))
                if tcore and (country, tcore, int(tid)) not in seen_club_core_country:
                    seen_club_core_country.add((country, tcore, int(tid)))
                    clubs_core_by_country[(country, tcore)].append((int(tid), tname))
            if (tnorm, int(tid)) not in seen_club_global:
                seen_club_global.add((tnorm, int(tid)))
                clubs_global[tnorm].append((int(tid), tname))

        pid = row.get("player_id_identity")
        pname = row.get("player_name_identity") or ""
        if pid is None or not pname:
            continue
        pid_int = int(pid)

        existing_meta = player_meta.get(pid_int)
        if existing_meta is None:
            player_meta[pid_int] = {
                "player_name": pname,
                "birth_date": row.get("birth_date_identity"),
                "nationality": row.get("nationality_identity"),
                "is_initial": _is_initial_name(pname),
            }
        else:
            if not existing_meta["birth_date"] and row.get("birth_date_identity"):
                existing_meta["birth_date"] = row.get("birth_date_identity")
            if not existing_meta["nationality"] and row.get("nationality_identity"):
                existing_meta["nationality"] = row.get("nationality_identity")

        pnorm = _norm(pname)
        toks = _name_tokens(pname)
        fl = (toks[0], toks[-1]) if len(toks) >= 2 else None
        init_key = (toks[0][0], toks[-1]) if len(toks) >= 2 else None

        if tid is not None:
            tid_int = int(tid)
            players_by_team_exact[(tid_int, pnorm)].add(pid_int)
            if fl:
                players_by_team_fl[(tid_int, fl[0], fl[1])].add(pid_int)
            if init_key:
                players_by_team_init[(tid_int, init_key[0], init_key[1])].add(pid_int)

        if country:
            players_by_country_exact[(country, pnorm)].add(pid_int)
            if fl:
                players_by_country_fl[(country, fl[0], fl[1])].add(pid_int)
            if init_key:
                players_by_country_init[(country, init_key[0], init_key[1])].add(pid_int)
            if country in _SOUTH_AMERICA_COUNTRIES:
                players_sa_exact[pnorm].add(pid_int)
                if fl:
                    players_sa_fl[fl].add(pid_int)
                if init_key:
                    players_sa_init[init_key].add(pid_int)

        if len(toks) >= 2:
            players_global_exact[pnorm].add(pid_int)

    return {
        "clubs_by_league": clubs_by_league,
        "clubs_core_by_league": clubs_core_by_league,
        "clubs_by_country": clubs_by_country,
        "clubs_core_by_country": clubs_core_by_country,
        "clubs_global": clubs_global,
        "player_meta": player_meta,
        "players_by_team_exact": players_by_team_exact,
        "players_by_team_fl": players_by_team_fl,
        "players_by_team_init": players_by_team_init,
        "players_by_country_exact": players_by_country_exact,
        "players_by_country_fl": players_by_country_fl,
        "players_by_country_init": players_by_country_init,
        "players_sa_exact": players_sa_exact,
        "players_sa_fl": players_sa_fl,
        "players_sa_init": players_sa_init,
        "players_global_exact": players_global_exact,
    }


def _resolve_club(
    sf_team_id: int,
    sf_team_name: str,
    sf_team_slug: str,
    af_league_id: int,
    country_norm: str,
    idx: dict[str, Any],
) -> tuple[int, str, bool]:
    """Return (team_id, team_name, matched_existing)."""
    tnorm = _norm(sf_team_name)
    tcore = _club_core_norm(sf_team_name)
    slug_norm = _norm(sf_team_slug)

    # 0. Explicit country-scoped alias
    alias_norm = _CLUB_ALIASES_BY_COUNTRY.get((country_norm, tnorm))
    if alias_norm:
        hit = idx["clubs_by_country"].get((country_norm, alias_norm))
        if hit:
            return hit[0], hit[1], True
        alias_core = _club_core_norm(alias_norm)
        country_core_hits = idx["clubs_core_by_country"].get((country_norm, alias_core), [])
        if len(country_core_hits) == 1:
            return country_core_hits[0][0], country_core_hits[0][1], True

    # 1. Same league exact / core / slug
    hit = idx["clubs_by_league"].get((af_league_id, tnorm))
    if hit:
        return hit[0], hit[1], True

    hit = idx["clubs_core_by_league"].get((af_league_id, tcore))
    if hit:
        return hit[0], hit[1], True

    if slug_norm:
        hit = idx["clubs_by_league"].get((af_league_id, slug_norm))
        if hit:
            return hit[0], hit[1], True

    # 2. Same country exact / slug / unique core
    hit = idx["clubs_by_country"].get((country_norm, tnorm))
    if hit:
        return hit[0], hit[1], True

    if slug_norm:
        hit = idx["clubs_by_country"].get((country_norm, slug_norm))
        if hit:
            return hit[0], hit[1], True

    country_core_hits = idx["clubs_core_by_country"].get((country_norm, tcore), [])
    if len(country_core_hits) == 1:
        return country_core_hits[0][0], country_core_hits[0][1], True

    # 3. Unique global exact match
    global_hits = idx["clubs_global"].get(tnorm, [])
    if len(global_hits) == 1:
        return global_hits[0][0], global_hits[0][1], True

    return RESERVED_CLUB_ID_OFFSET + sf_team_id, sf_team_name, False


def _resolve_player(
    sf_player_id: int,
    sf_player_name: str,
    resolved_team_id: int,
    country_norm: str,
    idx: dict[str, Any],
) -> tuple[int, dict[str, Any] | None]:
    """Return (player_id, matched_meta_or_None)."""
    pnorm = _norm(sf_player_name)
    toks = _name_tokens(sf_player_name)
    fl = (toks[0], toks[-1]) if len(toks) >= 2 else None
    init_key = (toks[0][0], toks[-1]) if len(toks) >= 2 else None
    meta_map = idx["player_meta"]

    # 1. Same resolved club (highest precision)
    cands = idx["players_by_team_exact"].get((resolved_team_id, pnorm))
    if cands and len(cands) == 1:
        pid = next(iter(cands))
        return pid, meta_map.get(pid)

    if fl:
        cands = idx["players_by_team_fl"].get((resolved_team_id, fl[0], fl[1]))
        if cands and len(cands) == 1:
            pid = next(iter(cands))
            return pid, meta_map.get(pid)

    if init_key:
        cands = idx["players_by_team_init"].get((resolved_team_id, init_key[0], init_key[1]))
        if cands and len(cands) == 1:
            pid = next(iter(cands))
            return pid, meta_map.get(pid)

    # 2. Same country exact / first+last / initial-only (for C. Jaime -> Cristian Jaime)
    cands = idx["players_by_country_exact"].get((country_norm, pnorm))
    if cands and len(cands) == 1:
        pid = next(iter(cands))
        return pid, meta_map.get(pid)

    if fl:
        cands = idx["players_by_country_fl"].get((country_norm, fl[0], fl[1]))
        if cands and len(cands) == 1:
            pid = next(iter(cands))
            return pid, meta_map.get(pid)

    if init_key:
        cands = idx["players_by_country_init"].get((country_norm, init_key[0], init_key[1]))
        if cands:
            init_only = [p for p in cands if meta_map.get(p, {}).get("is_initial")]
            if len(init_only) == 1:
                pid = init_only[0]
                return pid, meta_map.get(pid)

    # 3. South America cross-border loan/transfer (e.g. Argentina -> Uruguay)
    if country_norm in _SOUTH_AMERICA_COUNTRIES:
        cands = idx["players_sa_exact"].get(pnorm)
        if cands and len(cands) == 1:
            pid = next(iter(cands))
            return pid, meta_map.get(pid)

        if fl:
            cands = idx["players_sa_fl"].get(fl)
            if cands and len(cands) == 1:
                pid = next(iter(cands))
                return pid, meta_map.get(pid)

        if init_key:
            cands = idx["players_sa_init"].get(init_key)
            if cands:
                init_only = [p for p in cands if meta_map.get(p, {}).get("is_initial")]
                if len(init_only) == 1:
                    pid = init_only[0]
                    return pid, meta_map.get(pid)

    # 4. Global exact full name (when unique)
    if len(toks) >= 2:
        cands = idx["players_global_exact"].get(pnorm)
        if cands and len(cands) == 1:
            pid = next(iter(cands))
            return pid, meta_map.get(pid)

    return RESERVED_PLAYER_ID_OFFSET + sf_player_id, None


def load_sofascore_supplement_rows(
    raw_dir: Path,
    existing_dedup: dict[tuple[int, int, int, int | str], dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Load complementary Sofascore rows for sparse API-Football (league_id, season) pairs.

    Returns (rows_to_inject, summary_dict). Also persists `raw/_sofascore/id_map.json`.
    """
    sofa_root = raw_dir / "_sofascore"
    if not sofa_root.is_dir():
        return [], {"leagues_loaded": 0, "rows_added": 0}

    stat_files = sorted(sofa_root.glob("season=*/league=*/statistics.json"))
    if not stat_files:
        return [], {"leagues_loaded": 0, "rows_added": 0}

    # Count existing API-Football rows per (league_id, season)
    af_counts: dict[tuple[int, int], int] = defaultdict(int)
    for (_pid, season_val, _tid, lkey) in existing_dedup:
        if isinstance(lkey, int):
            af_counts[(lkey, season_val)] += 1

    bronze_idx = _build_bronze_indexes(list(existing_dedup.values()))

    injected_rows: list[dict[str, Any]] = []
    club_id_map: dict[str, dict[str, Any]] = {}
    player_id_map: dict[str, dict[str, Any]] = {}
    leagues_loaded = 0
    leagues_skipped = 0

    for stat_file in stat_files:
        try:
            bundle = json.loads(stat_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue

        af_league_id = _to_int(bundle.get("af_league_id"), default=-1)
        season = _to_int(bundle.get("season"), default=-1)
        if af_league_id < 0 or season < 0:
            continue

        # STRICT COMPLEMENT RULE: never overwrite leagues with >= 50 API-Football rows
        if af_counts.get((af_league_id, season), 0) >= SPARSE_LEAGUE_THRESHOLD:
            leagues_skipped += 1
            continue

        af_league_name = str(bundle.get("af_league_name") or "")
        country = str(bundle.get("country") or "")
        country_norm = _norm(country)

        # Group by (sf_player_id, sf_team_id) to merge Apertura + Clausura cleanly
        grouped: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
        for rec in bundle.get("records") or []:
            data = rec.get("data") or {}
            pl = data.get("player") or {}
            tm = data.get("team") or {}
            sf_pid = pl.get("id")
            sf_tid = tm.get("id")
            if sf_pid is None or sf_tid is None:
                continue
            grouped[(int(sf_pid), int(sf_tid))].append(rec)

        leagues_loaded += 1

        for (sf_pid, sf_tid), rec_list in grouped.items():
            # Deduplicate same sub_tournament + player + team (in case player appeared under 2 pos filters)
            by_sub: dict[tuple[int, int], dict[str, Any]] = {}
            for rec in rec_list:
                sub_key = (
                    _to_int(rec.get("sub_tournament_id")),
                    _to_int(rec.get("sub_season_id")),
                )
                prev = by_sub.get(sub_key)
                cur_mins = _to_int((rec.get("data") or {}).get("minutesPlayed"))
                prev_mins = _to_int((prev.get("data") or {}).get("minutesPlayed")) if prev else -1
                if prev is None or cur_mins > prev_mins:
                    by_sub[sub_key] = rec

            merged_recs = list(by_sub.values())
            primary_rec = max(
                merged_recs,
                key=lambda r: _to_int((r.get("data") or {}).get("minutesPlayed")),
            )
            p_data = primary_rec.get("data") or {}
            sf_player_name = str((p_data.get("player") or {}).get("name") or "").strip()
            sf_team_obj = p_data.get("team") or {}
            sf_team_name = str(sf_team_obj.get("name") or "").strip()
            sf_team_slug = str(sf_team_obj.get("slug") or "").strip()
            pos_code = str(primary_rec.get("position_code") or "").upper()
            canonical_pos = _POS_CODE_TO_CANONICAL.get(pos_code)

            resolved_tid, resolved_tname, club_matched = _resolve_club(
                sf_tid, sf_team_name, sf_team_slug, af_league_id, country_norm, bronze_idx
            )
            club_id_map[str(sf_tid)] = {
                "sofascore_name": sf_team_name,
                "resolved_team_id": resolved_tid,
                "resolved_name": resolved_tname,
                "matched_api_football": club_matched,
            }

            resolved_pid, matched_meta = _resolve_player(
                sf_pid, sf_player_name, resolved_tid, country_norm, bronze_idx
            )
            player_id_map[str(sf_pid)] = {
                "sofascore_name": sf_player_name,
                "resolved_player_id": resolved_pid,
                "matched_api_football": matched_meta is not None,
            }

            # Sum stats across Apertura + Clausura sub-tournaments
            appearances = 0
            lineups = 0
            minutes = 0
            rating_num = 0.0
            rating_den = 0
            goals = 0
            assists = 0
            shots_total = 0
            shots_on = 0
            passes_total = 0
            passes_key = 0
            dribbles_success = 0
            dribbles_attempts = 0
            fouls_drawn = 0
            penalties_won = 0
            penalties_scored = 0
            penalties_missed = 0
            tackles_total = 0
            blocks = 0
            interceptions = 0
            duels_won = 0
            duels_total = 0
            fouls_committed = 0
            penalties_committed = 0
            yellow_cards = 0
            red_cards = 0
            goals_conceded = 0
            saves = 0
            penalties_saved = 0

            for rec in merged_recs:
                d = rec.get("data") or {}
                m = _to_int(d.get("minutesPlayed"))
                apps = _to_int(d.get("appearances"))
                minutes += m
                appearances += apps
                lineups += _to_int(d.get("matchesStarted"))
                rat = _to_float(d.get("rating"))
                if rat is not None and m > 0:
                    rating_num += rat * m
                    rating_den += m
                goals += _to_int(d.get("goals"))
                assists += _to_int(d.get("assists"))
                shots_total += _to_int(d.get("totalShots"))
                shots_on += _to_int(d.get("shotsOnTarget"))
                passes_total += _to_int(d.get("totalPasses"))
                passes_key += _to_int(d.get("keyPasses"))
                ds = _to_int(d.get("successfulDribbles"))
                dribbles_success += ds
                dribbles_attempts += _derive_attempts(
                    ds, _to_float(d.get("successfulDribblesPercentage"))
                )
                fouls_drawn += _to_int(d.get("wasFouled"))
                penalties_won += _to_int(d.get("penaltyWon"))
                p_scored = _to_int(d.get("penaltyGoals"))
                p_taken = _to_int(d.get("penaltiesTaken"))
                penalties_scored += p_scored
                penalties_missed += max(0, p_taken - p_scored)
                tackles_total += _to_int(d.get("tackles"))
                blocks += _to_int(d.get("blockedShots"))
                interceptions += _to_int(d.get("interceptions"))
                dw = _to_int(d.get("totalDuelsWon"))
                duels_won += dw
                duels_total += _derive_attempts(
                    dw, _to_float(d.get("totalDuelsWonPercentage"))
                )
                fouls_committed += _to_int(d.get("fouls"))
                penalties_committed += _to_int(d.get("penaltyConceded"))
                yellow_cards += _to_int(d.get("yellowCards"))
                red_cards += _to_int(d.get("redCards"))
                goals_conceded += _to_int(d.get("goalsConceded"))
                saves += _to_int(d.get("saves"))
                penalties_saved += _to_int(d.get("penaltySave"))

            if appearances == 0 and minutes == 0:
                continue

            rating_val = round(rating_num / rating_den, 2) if rating_den > 0 else None
            birth_date = matched_meta.get("birth_date") if matched_meta else None
            nationality = matched_meta.get("nationality") if matched_meta else None
            player_display_name = (
                matched_meta["player_name"]
                if matched_meta and not matched_meta.get("is_initial")
                else sf_player_name
            )

            injected_rows.append(
                {
                    "player_id_identity": resolved_pid,
                    "player_name_identity": player_display_name,
                    "birth_date_identity": birth_date,
                    "age_identity": _compute_age_for_season(birth_date, season),
                    "nationality_identity": nationality,
                    "position_identity": canonical_pos,
                    "season_identity": season,
                    "team_id_identity": resolved_tid,
                    "team_name_identity": resolved_tname,
                    "league_id_identity": af_league_id,
                    "league_name_identity": af_league_name,
                    "league_country_identity": country,
                    "appearances_participation": appearances,
                    "lineups_participation": lineups,
                    "minutes_participation": minutes,
                    "sub_in_participation": max(0, appearances - lineups),
                    "sub_out_participation": 0,
                    "bench_participation": 0,
                    "captain_apps_participation": 0,
                    "rating_participation": rating_val,
                    "goals_offensive": goals,
                    "assists_offensive": assists,
                    "shots_total_offensive": shots_total,
                    "shots_on_offensive": shots_on,
                    "passes_total_offensive": passes_total,
                    "passes_key_offensive": passes_key,
                    "dribbles_attempts_offensive": dribbles_attempts,
                    "dribbles_success_offensive": dribbles_success,
                    "fouls_drawn_offensive": fouls_drawn,
                    "penalties_won_offensive": penalties_won,
                    "penalties_scored_offensive": penalties_scored,
                    "penalties_missed_offensive": penalties_missed,
                    "tackles_total_defensive": tackles_total,
                    "blocks_defensive": blocks,
                    "interceptions_defensive": interceptions,
                    "duels_total_defensive": duels_total,
                    "duels_won_defensive": duels_won,
                    "dribbled_past_defensive": 0,
                    "fouls_committed_defensive": fouls_committed,
                    "penalties_committed_defensive": penalties_committed,
                    "yellow_cards_defensive": yellow_cards,
                    "yellowred_cards_defensive": 0,
                    "red_cards_defensive": red_cards,
                    "goals_conceded_defensive": goals_conceded,
                    "saves_defensive": saves,
                    "penalties_saved_defensive": penalties_saved,
                }
            )

    id_map_path = sofa_root / "id_map.json"
    try:
        id_map_path.write_text(
            json.dumps(
                {
                    "clubs": club_id_map,
                    "players_matched_count": sum(
                        1 for v in player_id_map.values() if v["matched_api_football"]
                    ),
                    "players_new_count": sum(
                        1 for v in player_id_map.values() if not v["matched_api_football"]
                    ),
                    "players": player_id_map,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
    except OSError:
        pass

    summary = {
        "leagues_loaded": leagues_loaded,
        "leagues_skipped_already_covered": leagues_skipped,
        "rows_added": len(injected_rows),
        "clubs_matched": sum(1 for v in club_id_map.values() if v["matched_api_football"]),
        "clubs_new": sum(1 for v in club_id_map.values() if not v["matched_api_football"]),
        "players_matched": sum(
            1 for v in player_id_map.values() if v["matched_api_football"]
        ),
        "players_new": sum(
            1 for v in player_id_map.values() if not v["matched_api_football"]
        ),
    }
    return injected_rows, summary
