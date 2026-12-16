#!/usr/bin/env python3
"""Zero-dependency offline Bronze raw_fixtures -> Silver coach_season_club.csv consolidator.

Reads:
  - Bronze raw_fixtures/season=*/league=*/batch_*.json
  - Optional ClubElo snapshots (via ClubEloClient)
  - Optional config/competitions.json (for active_season and competition types)

Produces:
  - Silver coach_season_club.csv (and optional .csv.gz) aggregated by (coach_id, team_id, season)
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.aggregator import infer_current_season
from scripts.build_gold_layer import _format_bytes, _gzip_file_atomic
from scripts.clubelo import ClubEloClient
from scripts.fetch_fixtures_harvest import DEFAULT_RAW_FIXTURES_DIR, FINISHED_STATUSES
from scripts.fetch_league_harvest import DEFAULT_CONFIG_PATH


DEFAULT_OUT_FILE = Path("data_lake") / "silver" / "coach_season_club.csv"

COACH_SILVER_COLUMNS: list[str] = [
    # _identity (16)
    "record_id_identity",
    "record_label_identity",
    "coach_id_identity",
    "coach_name_identity",
    "coach_photo_identity",
    "team_id_identity",
    "team_name_identity",
    "season_identity",
    "is_current_season_identity",
    "last_season_seen_identity",
    "primary_league_id_identity",
    "primary_league_identity",
    "primary_league_country_identity",
    "competitions_count_identity",
    "first_match_date_identity",
    "last_match_date_identity",
    # _results (15)
    "matches_results",
    "wins_results",
    "draws_results",
    "losses_results",
    "win_rate_pct_results",
    "points_results",
    "ppg_results",
    "goals_for_results",
    "goals_against_results",
    "goal_diff_results",
    "goals_for_pg_results",
    "goals_against_pg_results",
    "clean_sheets_results",
    "clean_sheet_pct_results",
    "failed_to_score_results",
    # _xg (14)
    "xg_matches_xg",
    "xg_coverage_pct_xg",
    "xg_for_xg",
    "xg_against_xg",
    "xg_diff_xg",
    "xg_for_pg_xg",
    "xg_against_pg_xg",
    "xg_diff_pg_xg",
    "goals_minus_xg_xg",
    "goals_against_minus_xga_xg",
    "xpts_xg",
    "xpts_pg_xg",
    "points_minus_xpts_xg",
    "goals_prevented_total_xg",
    # _tactical (11)
    "possession_avg_pct_tactical",
    "shots_for_pg_tactical",
    "shots_against_pg_tactical",
    "shots_on_target_pg_tactical",
    "shots_insidebox_pct_tactical",
    "passes_pg_tactical",
    "pass_accuracy_pct_tactical",
    "corners_pg_tactical",
    "fouls_pg_tactical",
    "primary_formation_tactical",
    "formations_used_count_tactical",
    # _elo (3)
    "team_elo_elo",
    "league_avg_elo_elo",
    "team_vs_league_elo_diff_elo",
]


@dataclass
class CoachSilverSummary:
    """Quality report summary returned by build_coach_silver."""

    total_rows: int
    unique_coaches: int
    unique_fixtures_loaded: int
    total_matches_processed: int
    rows_with_xg: int
    rows_xg_coverage_pct: float
    matches_with_xg: int
    matches_xg_coverage_pct: float
    elo_matched_rows: int
    elo_match_rate_pct: float
    out_file: Path
    out_file_bytes: int
    gz_file: Path | None = None
    gz_file_bytes: int = 0


def _safe_int(value: Any) -> int | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _parse_stat_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        fval = float(value)
        return fval if math.isfinite(fval) else None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("%"):
        text = text[:-1].strip()
    try:
        fval = float(text)
    except ValueError:
        return None
    return fval if math.isfinite(fval) else None


def _parse_int_prefix(name: str, prefix: str) -> int | None:
    if not name.startswith(prefix):
        return None
    tail = name[len(prefix) :]
    head = tail.split("_", 1)[0]
    return int(head) if head.isdigit() else None


def _read_json(path: Path) -> Any | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[warn] Skipping unreadable JSON {path}: {exc}", file=sys.stderr)
        return None


def load_config_metadata(config_path: Path | None) -> tuple[int, dict[int, str]]:
    """Return (active_season, {league_id: competition_type}) from competitions.json."""
    active_season: int | None = None
    comp_types: dict[int, str] = {}
    if config_path is not None and config_path.is_file():
        data = _read_json(config_path)
        if isinstance(data, dict):
            active_season = _safe_int(data.get("active_season"))
            comps = data.get("competitions")
            if isinstance(comps, list):
                for comp in comps:
                    if not isinstance(comp, dict):
                        continue
                    lid = _safe_int(comp.get("id"))
                    if lid is not None:
                        comp_types[lid] = str(comp.get("type") or "").strip()
    if active_season is None:
        active_season = infer_current_season()
    return active_season, comp_types


def compute_poisson_xpts(xg_for: float, xg_against: float, max_goals: int = 10) -> float:
    """Compute single-match expected points via exact independent Poisson(0..max_goals) grid."""
    lam_f = max(0.0, float(xg_for))
    lam_a = max(0.0, float(xg_against))
    exp_f = math.exp(-lam_f)
    exp_a = math.exp(-lam_a)
    p_for = [exp_f * (lam_f ** k) / math.factorial(k) for k in range(max_goals + 1)]
    p_against = [exp_a * (lam_a ** k) / math.factorial(k) for k in range(max_goals + 1)]

    p_win = 0.0
    p_draw = 0.0
    for i in range(max_goals + 1):
        pi = p_for[i]
        p_draw += pi * p_against[i]
        for j in range(i):
            p_win += pi * p_against[j]
    return 3.0 * p_win + p_draw


def _extract_team_stats_map(fixture_obj: dict[str, Any]) -> dict[int, dict[str, float | None]]:
    """Index API-Football fixture statistics by team_id with lowercased stat keys."""
    result: dict[int, dict[str, float | None]] = {}
    stats_entries = fixture_obj.get("statistics") or []
    if not isinstance(stats_entries, list):
        return result
    for entry in stats_entries:
        if not isinstance(entry, dict):
            continue
        team = entry.get("team") or {}
        tid = _safe_int(team.get("id")) if isinstance(team, dict) else None
        if tid is None:
            continue
        items = entry.get("statistics") or []
        if not isinstance(items, list):
            continue
        parsed: dict[str, float | None] = {}
        for stat in items:
            if not isinstance(stat, dict):
                continue
            stype = str(stat.get("type") or "").strip().lower()
            if stype:
                parsed[stype] = _parse_stat_float(stat.get("value"))
        result[tid] = parsed
    return result


def _extract_lineups_map(fixture_obj: dict[str, Any]) -> dict[int, dict[str, Any]]:
    """Index API-Football fixture lineups by team_id."""
    result: dict[int, dict[str, Any]] = {}
    lineups = fixture_obj.get("lineups") or []
    if not isinstance(lineups, list):
        return result
    for entry in lineups:
        if not isinstance(entry, dict):
            continue
        team = entry.get("team") or {}
        tid = _safe_int(team.get("id")) if isinstance(team, dict) else None
        if tid is not None:
            result[tid] = entry
    return result


def _fixture_richness(fixture_obj: dict[str, Any]) -> tuple[int, int]:
    """Score a fixture record by presence of lineups and statistics for deduplication."""
    lineups = fixture_obj.get("lineups")
    stats = fixture_obj.get("statistics")
    has_lineups = 1 if isinstance(lineups, list) and len(lineups) > 0 else 0
    has_stats = 1 if isinstance(stats, list) and len(stats) > 0 else 0
    return (has_lineups + has_stats, has_lineups)


def load_deduplicated_fixtures(raw_fixtures_dir: Path) -> dict[int, tuple[int, dict[str, Any]]]:
    """Stream all batch_*.json under raw_fixtures_dir and deduplicate by fixture.id.

    Returns {fixture_id: (fallback_season, fixture_obj)}.
    """
    dedup: dict[int, tuple[int, dict[str, Any]]] = {}
    if not raw_fixtures_dir.is_dir():
        return dedup

    for season_dir in sorted(raw_fixtures_dir.glob("season=*")):
        if not season_dir.is_dir():
            continue
        folder_season = _parse_int_prefix(season_dir.name, "season=")
        if folder_season is None:
            continue

        for batch_path in sorted(season_dir.glob("league=*/batch_*.json")):
            if not batch_path.is_file():
                continue
            payload = _read_json(batch_path)
            if not isinstance(payload, dict):
                continue
            response = payload.get("response") or []
            if not isinstance(response, list):
                continue

            for item in response:
                if not isinstance(item, dict):
                    continue
                fixture = item.get("fixture") or {}
                if not isinstance(fixture, dict):
                    continue
                fid = _safe_int(fixture.get("id"))
                if fid is None:
                    continue
                status = fixture.get("status") or {}
                short_status = (
                    str(status.get("short") or "").strip().upper()
                    if isinstance(status, dict)
                    else ""
                )
                if short_status not in FINISHED_STATUSES:
                    continue

                if fid not in dedup:
                    dedup[fid] = (folder_season, item)
                else:
                    existing_season, existing_item = dedup[fid]
                    if _fixture_richness(item) > _fixture_richness(existing_item):
                        dedup[fid] = (existing_season, item)

    return dedup


@dataclass
class _CoachSeasonAcc:
    """Mutable accumulator for a single (coach_id, team_id, season) stint."""

    coach_id: int
    team_id: int
    season: int
    coach_names: Counter[str] = field(default_factory=Counter)
    coach_photo: str = ""
    team_names: Counter[str] = field(default_factory=Counter)
    league_counts: Counter[int] = field(default_factory=Counter)
    league_meta: dict[int, tuple[str, str]] = field(default_factory=dict)
    match_dates: list[str] = field(default_factory=list)

    # _results
    matches: int = 0
    wins: int = 0
    draws: int = 0
    losses: int = 0
    points: int = 0
    goals_for: int = 0
    goals_against: int = 0
    clean_sheets: int = 0
    failed_to_score: int = 0

    # _xg (strictly over matches where BOTH xg_for and xg_against are non-null)
    xg_matches: int = 0
    xg_for_sum: float = 0.0
    xg_against_sum: float = 0.0
    xg_goals_for_sum: int = 0
    xg_goals_against_sum: int = 0
    xg_points_sum: int = 0
    xpts_sum: float = 0.0
    goals_prevented_sum: float = 0.0
    goals_prevented_count: int = 0

    # _tactical
    possession_sum: float = 0.0
    possession_count: int = 0
    shots_for_sum: float = 0.0
    shots_for_count: int = 0
    shots_against_sum: float = 0.0
    shots_against_count: int = 0
    shots_on_target_sum: float = 0.0
    shots_on_target_count: int = 0
    shots_insidebox_sum: float = 0.0
    shots_total_for_insidebox_sum: float = 0.0
    passes_total_sum: float = 0.0
    passes_total_count: int = 0
    passes_accurate_sum: float = 0.0
    passes_total_for_acc_sum: float = 0.0
    pass_pct_fallback_sum: float = 0.0
    pass_pct_fallback_count: int = 0
    corners_sum: float = 0.0
    corners_count: int = 0
    fouls_sum: float = 0.0
    fouls_count: int = 0
    formations: Counter[str] = field(default_factory=Counter)


def _mean_or_none(total: float, count: int) -> float | None:
    if count <= 0:
        return None
    return round(total / count, 2)


def _select_primary_league(
    league_counts: Counter[int],
    comp_types: dict[int, str],
) -> int | None:
    if not league_counts:
        return None
    # Sort by: most matches desc, League before Cup, smallest league_id asc
    def sort_key(item: tuple[int, int]) -> tuple[int, int, int]:
        lid, count = item
        is_domestic_league = 1 if comp_types.get(lid, "").lower() == "league" else 0
        return (-count, -is_domestic_league, lid)

    return min(league_counts.items(), key=sort_key)[0]


def _select_most_common_str(counter: Counter[str], fallback: str = "") -> str:
    if not counter:
        return fallback
    return min(counter.items(), key=lambda item: (-item[1], item[0]))[0]


def aggregate_coach_records(
    fixtures_by_id: dict[int, tuple[int, dict[str, Any]]],
    *,
    active_season: int,
    comp_types: dict[int, str],
    clubelo_client: ClubEloClient | None = None,
    skip_elo: bool = False,
) -> tuple[list[dict[str, Any]], int, int]:
    """Aggregate deduplicated fixtures into (rows, total_matches_processed, matches_with_xg)."""
    accumulators: dict[tuple[int, int, int], _CoachSeasonAcc] = {}
    max_season_by_coach: dict[int, int] = {}
    total_matches_processed = 0
    total_matches_with_xg = 0

    for _fid, (folder_season, item) in sorted(fixtures_by_id.items()):
        fixture = item.get("fixture") or {}
        league = item.get("league") or {}
        teams = item.get("teams") or {}
        goals = item.get("goals") or {}

        if not isinstance(teams, dict) or not isinstance(goals, dict):
            continue

        goals_home = _safe_int(goals.get("home"))
        goals_away = _safe_int(goals.get("away"))
        if goals_home is None or goals_away is None:
            continue

        season = _safe_int(league.get("season")) if isinstance(league, dict) else None
        if season is None:
            season = folder_season

        league_id = _safe_int(league.get("id")) if isinstance(league, dict) else None
        league_name = str(league.get("name") or "").strip() if isinstance(league, dict) else ""
        league_country = str(league.get("country") or "").strip() if isinstance(league, dict) else ""

        raw_date = str(fixture.get("date") or "").strip() if isinstance(fixture, dict) else ""
        match_date = raw_date[:10] if len(raw_date) >= 10 else ""

        lineups_by_team = _extract_lineups_map(item)
        stats_by_team = _extract_team_stats_map(item)

        home_team = teams.get("home") or {}
        away_team = teams.get("away") or {}
        if not isinstance(home_team, dict) or not isinstance(away_team, dict):
            continue

        home_id = _safe_int(home_team.get("id"))
        away_id = _safe_int(away_team.get("id"))
        if home_id is None or away_id is None:
            continue

        sides = (
            (home_id, str(home_team.get("name") or "").strip(), away_id, goals_home, goals_away),
            (away_id, str(away_team.get("name") or "").strip(), home_id, goals_away, goals_home),
        )

        for team_id, team_name, opp_id, gf, ga in sides:
            lineup = lineups_by_team.get(team_id)
            if not lineup:
                continue
            coach = lineup.get("coach")
            if not isinstance(coach, dict):
                continue
            coach_id = _safe_int(coach.get("id"))
            if coach_id is None:
                continue

            coach_name = str(coach.get("name") or "").strip()
            coach_photo = str(coach.get("photo") or "").strip()
            formation = str(lineup.get("formation") or "").strip()

            key = (coach_id, team_id, season)
            acc = accumulators.get(key)
            if acc is None:
                acc = _CoachSeasonAcc(coach_id=coach_id, team_id=team_id, season=season)
                accumulators[key] = acc

            if coach_id not in max_season_by_coach or season > max_season_by_coach[coach_id]:
                max_season_by_coach[coach_id] = season

            if coach_name:
                acc.coach_names[coach_name] += 1
            if coach_photo:
                acc.coach_photo = coach_photo
            if team_name:
                acc.team_names[team_name] += 1
            if league_id is not None:
                acc.league_counts[league_id] += 1
                if league_id not in acc.league_meta or (league_name and not acc.league_meta[league_id][0]):
                    acc.league_meta[league_id] = (league_name, league_country)
            if match_date:
                acc.match_dates.append(match_date)

            # Results
            acc.matches += 1
            total_matches_processed += 1
            acc.goals_for += gf
            acc.goals_against += ga
            if gf > ga:
                acc.wins += 1
                pts = 3
            elif gf == ga:
                acc.draws += 1
                pts = 1
            else:
                acc.losses += 1
                pts = 0
            acc.points += pts
            if ga == 0:
                acc.clean_sheets += 1
            if gf == 0:
                acc.failed_to_score += 1

            # Formation
            if formation:
                acc.formations[formation] += 1

            # Match statistics
            team_stats = stats_by_team.get(team_id, {})
            opp_stats = stats_by_team.get(opp_id, {})

            # xG metrics (strictly when BOTH team and opponent expected_goals are non-null)
            xg_for = team_stats.get("expected_goals")
            xg_against = opp_stats.get("expected_goals")
            if xg_for is not None and xg_against is not None:
                acc.xg_matches += 1
                total_matches_with_xg += 1
                acc.xg_for_sum += xg_for
                acc.xg_against_sum += xg_against
                acc.xg_goals_for_sum += gf
                acc.xg_goals_against_sum += ga
                acc.xg_points_sum += pts
                acc.xpts_sum += compute_poisson_xpts(xg_for, xg_against)

            goals_prevented = team_stats.get("goals_prevented")
            if goals_prevented is not None:
                acc.goals_prevented_sum += goals_prevented
                acc.goals_prevented_count += 1

            # Tactical metrics
            poss = team_stats.get("ball possession")
            if poss is not None:
                acc.possession_sum += poss
                acc.possession_count += 1

            shots_for = team_stats.get("total shots")
            if shots_for is not None:
                acc.shots_for_sum += shots_for
                acc.shots_for_count += 1

            shots_against = opp_stats.get("total shots")
            if shots_against is not None:
                acc.shots_against_sum += shots_against
                acc.shots_against_count += 1

            shots_on_target = team_stats.get("shots on goal")
            if shots_on_target is not None:
                acc.shots_on_target_sum += shots_on_target
                acc.shots_on_target_count += 1

            shots_insidebox = team_stats.get("shots insidebox")
            if shots_insidebox is not None and shots_for is not None and shots_for > 0:
                acc.shots_insidebox_sum += shots_insidebox
                acc.shots_total_for_insidebox_sum += shots_for

            passes_total = team_stats.get("total passes")
            if passes_total is not None:
                acc.passes_total_sum += passes_total
                acc.passes_total_count += 1

            passes_accurate = team_stats.get("passes accurate")
            if passes_accurate is not None and passes_total is not None and passes_total > 0:
                acc.passes_accurate_sum += passes_accurate
                acc.passes_total_for_acc_sum += passes_total

            pass_pct = team_stats.get("passes %")
            if pass_pct is not None:
                acc.pass_pct_fallback_sum += pass_pct
                acc.pass_pct_fallback_count += 1

            corners = team_stats.get("corner kicks")
            if corners is not None:
                acc.corners_sum += corners
                acc.corners_count += 1

            fouls = team_stats.get("fouls")
            if fouls is not None:
                acc.fouls_sum += fouls
                acc.fouls_count += 1

    # ClubElo cache per (team_name, season)
    elo_cache: dict[tuple[str, int], dict[str, float | None]] = {}
    if not skip_elo and clubelo_client is None:
        clubelo_client = ClubEloClient()

    rows: list[dict[str, Any]] = []
    for acc in accumulators.values():
        n = acc.matches
        if n <= 0:
            continue

        coach_name = _select_most_common_str(acc.coach_names, fallback=f"Coach {acc.coach_id}")
        team_name = _select_most_common_str(acc.team_names, fallback=f"Team {acc.team_id}")
        primary_lid = _select_primary_league(acc.league_counts, comp_types)
        primary_league_name, primary_league_country = (
            acc.league_meta.get(primary_lid, ("", "")) if primary_lid is not None else ("", "")
        )
        first_date = min(acc.match_dates) if acc.match_dates else ""
        last_date = max(acc.match_dates) if acc.match_dates else ""

        # xG derived metrics
        m = acc.xg_matches
        xg_cov_pct = round(m / n * 100.0, 2)
        if m > 0:
            xg_for_total: float | None = round(acc.xg_for_sum, 2)
            xg_against_total: float | None = round(acc.xg_against_sum, 2)
            xg_diff_total: float | None = round(acc.xg_for_sum - acc.xg_against_sum, 2)
            xg_for_pg: float | None = round(acc.xg_for_sum / m, 2)
            xg_against_pg: float | None = round(acc.xg_against_sum / m, 2)
            xg_diff_pg: float | None = round((acc.xg_for_sum - acc.xg_against_sum) / m, 2)
            goals_minus_xg: float | None = round(acc.xg_goals_for_sum - acc.xg_for_sum, 2)
            goals_against_minus_xga: float | None = round(
                acc.xg_goals_against_sum - acc.xg_against_sum, 2
            )
            xpts_total: float | None = round(acc.xpts_sum, 2)
            xpts_pg: float | None = round(acc.xpts_sum / m, 2)
            points_minus_xpts: float | None = round(acc.xg_points_sum - acc.xpts_sum, 2)
        else:
            xg_for_total = None
            xg_against_total = None
            xg_diff_total = None
            xg_for_pg = None
            xg_against_pg = None
            xg_diff_pg = None
            goals_minus_xg = None
            goals_against_minus_xga = None
            xpts_total = None
            xpts_pg = None
            points_minus_xpts = None

        goals_prevented_total: float | None = (
            round(acc.goals_prevented_sum, 2) if acc.goals_prevented_count > 0 else None
        )

        # Tactical ratios
        shots_insidebox_pct: float | None = (
            round(acc.shots_insidebox_sum / acc.shots_total_for_insidebox_sum * 100.0, 2)
            if acc.shots_total_for_insidebox_sum > 0
            else None
        )
        if acc.passes_total_for_acc_sum > 0:
            pass_accuracy_pct: float | None = round(
                acc.passes_accurate_sum / acc.passes_total_for_acc_sum * 100.0, 2
            )
        else:
            pass_accuracy_pct = _mean_or_none(acc.pass_pct_fallback_sum, acc.pass_pct_fallback_count)

        primary_formation = _select_most_common_str(acc.formations, fallback="")
        formations_used_count = len(acc.formations)

        # ClubElo
        if skip_elo or clubelo_client is None:
            elo_data: dict[str, float | None] = {
                "team_elo_elo": None,
                "league_avg_elo_elo": None,
                "team_vs_league_elo_diff_elo": None,
            }
        else:
            elo_key = (team_name, acc.season)
            if elo_key not in elo_cache:
                elo_cache[elo_key] = clubelo_client.lookup_team_elo(team_name, acc.season)
            elo_data = elo_cache[elo_key]

        row: dict[str, Any] = {
            # _identity
            "record_id_identity": f"{acc.coach_id}_{acc.team_id}_{acc.season}",
            "record_label_identity": f"{coach_name} | {team_name} | {acc.season}",
            "coach_id_identity": acc.coach_id,
            "coach_name_identity": coach_name,
            "coach_photo_identity": acc.coach_photo,
            "team_id_identity": acc.team_id,
            "team_name_identity": team_name,
            "season_identity": acc.season,
            "is_current_season_identity": acc.season == active_season,
            "last_season_seen_identity": max_season_by_coach.get(acc.coach_id, acc.season),
            "primary_league_id_identity": primary_lid,
            "primary_league_identity": primary_league_name,
            "primary_league_country_identity": primary_league_country,
            "competitions_count_identity": len(acc.league_counts),
            "first_match_date_identity": first_date,
            "last_match_date_identity": last_date,
            # _results
            "matches_results": n,
            "wins_results": acc.wins,
            "draws_results": acc.draws,
            "losses_results": acc.losses,
            "win_rate_pct_results": round(acc.wins / n * 100.0, 2),
            "points_results": acc.points,
            "ppg_results": round(acc.points / n, 2),
            "goals_for_results": acc.goals_for,
            "goals_against_results": acc.goals_against,
            "goal_diff_results": acc.goals_for - acc.goals_against,
            "goals_for_pg_results": round(acc.goals_for / n, 2),
            "goals_against_pg_results": round(acc.goals_against / n, 2),
            "clean_sheets_results": acc.clean_sheets,
            "clean_sheet_pct_results": round(acc.clean_sheets / n * 100.0, 2),
            "failed_to_score_results": acc.failed_to_score,
            # _xg
            "xg_matches_xg": m,
            "xg_coverage_pct_xg": xg_cov_pct,
            "xg_for_xg": xg_for_total,
            "xg_against_xg": xg_against_total,
            "xg_diff_xg": xg_diff_total,
            "xg_for_pg_xg": xg_for_pg,
            "xg_against_pg_xg": xg_against_pg,
            "xg_diff_pg_xg": xg_diff_pg,
            "goals_minus_xg_xg": goals_minus_xg,
            "goals_against_minus_xga_xg": goals_against_minus_xga,
            "xpts_xg": xpts_total,
            "xpts_pg_xg": xpts_pg,
            "points_minus_xpts_xg": points_minus_xpts,
            "goals_prevented_total_xg": goals_prevented_total,
            # _tactical
            "possession_avg_pct_tactical": _mean_or_none(acc.possession_sum, acc.possession_count),
            "shots_for_pg_tactical": _mean_or_none(acc.shots_for_sum, acc.shots_for_count),
            "shots_against_pg_tactical": _mean_or_none(acc.shots_against_sum, acc.shots_against_count),
            "shots_on_target_pg_tactical": _mean_or_none(acc.shots_on_target_sum, acc.shots_on_target_count),
            "shots_insidebox_pct_tactical": shots_insidebox_pct,
            "passes_pg_tactical": _mean_or_none(acc.passes_total_sum, acc.passes_total_count),
            "pass_accuracy_pct_tactical": pass_accuracy_pct,
            "corners_pg_tactical": _mean_or_none(acc.corners_sum, acc.corners_count),
            "fouls_pg_tactical": _mean_or_none(acc.fouls_sum, acc.fouls_count),
            "primary_formation_tactical": primary_formation,
            "formations_used_count_tactical": formations_used_count,
            # _elo
            "team_elo_elo": elo_data.get("team_elo_elo"),
            "league_avg_elo_elo": elo_data.get("league_avg_elo_elo"),
            "team_vs_league_elo_diff_elo": elo_data.get("team_vs_league_elo_diff_elo"),
        }
        rows.append(row)

    rows.sort(
        key=lambda r: (
            -int(r["season_identity"]),
            -int(r["matches_results"]),
            int(r["coach_id_identity"]),
            int(r["team_id_identity"]),
        )
    )
    return rows, total_matches_processed, total_matches_with_xg


def _write_csv_atomic(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                formatted = {col: ("" if row.get(col) is None else row.get(col)) for col in columns}
                writer.writerow(formatted)
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path


def build_coach_silver(
    raw_fixtures_dir: Path,
    out_file: Path,
    *,
    config_path: Path | None = DEFAULT_CONFIG_PATH,
    skip_elo: bool = False,
    gzip_output: bool = False,
    clubelo_client: ClubEloClient | None = None,
) -> CoachSilverSummary:
    """Run the full offline Bronze raw_fixtures -> Silver coach_season_club.csv build."""
    active_season, comp_types = load_config_metadata(config_path)
    fixtures_by_id = load_deduplicated_fixtures(Path(raw_fixtures_dir))

    rows, total_matches, matches_with_xg = aggregate_coach_records(
        fixtures_by_id,
        active_season=active_season,
        comp_types=comp_types,
        clubelo_client=clubelo_client,
        skip_elo=skip_elo,
    )

    out_path = _write_csv_atomic(Path(out_file), COACH_SILVER_COLUMNS, rows)
    out_bytes = out_path.stat().st_size if out_path.is_file() else 0

    gz_path: Path | None = None
    gz_bytes = 0
    if gzip_output:
        gz_path = out_path.with_name(f"{out_path.name}.gz")
        _gzip_file_atomic(out_path, gz_path)
        gz_bytes = gz_path.stat().st_size if gz_path.is_file() else 0

    total_rows = len(rows)
    unique_coaches = len({int(r["coach_id_identity"]) for r in rows})
    rows_with_xg = sum(1 for r in rows if int(r["xg_matches_xg"]) > 0)
    rows_xg_pct = round(rows_with_xg / total_rows * 100.0, 2) if total_rows > 0 else 0.0
    matches_xg_pct = round(matches_with_xg / total_matches * 100.0, 2) if total_matches > 0 else 0.0
    elo_matched = sum(1 for r in rows if r.get("team_elo_elo") is not None)
    elo_rate = round(elo_matched / total_rows * 100.0, 2) if total_rows > 0 else 0.0

    return CoachSilverSummary(
        total_rows=total_rows,
        unique_coaches=unique_coaches,
        unique_fixtures_loaded=len(fixtures_by_id),
        total_matches_processed=total_matches,
        rows_with_xg=rows_with_xg,
        rows_xg_coverage_pct=rows_xg_pct,
        matches_with_xg=matches_with_xg,
        matches_xg_coverage_pct=matches_xg_pct,
        elo_matched_rows=elo_matched,
        elo_match_rate_pct=elo_rate,
        out_file=out_path,
        out_file_bytes=out_bytes,
        gz_file=gz_path,
        gz_file_bytes=gz_bytes,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Offline Bronze raw_fixtures -> Silver coach_season_club.csv consolidator.",
    )
    parser.add_argument(
        "--raw-fixtures-dir",
        type=Path,
        default=DEFAULT_RAW_FIXTURES_DIR,
        help="Bronze raw fixtures root directory (default: data_lake/raw_fixtures).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help="Output Silver CSV path (default: data_lake/silver/coach_season_club.csv).",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to competitions JSON config for active_season (default: config/competitions.json).",
    )
    parser.add_argument(
        "--skip-elo",
        action="store_true",
        help="Skip ClubElo enrichment (leave _elo columns empty).",
    )
    parser.add_argument(
        "--gzip",
        action="store_true",
        help="Also emit a gzip-compressed copy (<out-file>.gz).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    summary = build_coach_silver(
        raw_fixtures_dir=args.raw_fixtures_dir,
        out_file=args.out_file,
        config_path=args.config,
        skip_elo=args.skip_elo,
        gzip_output=args.gzip,
    )

    print("=== Coach Silver Build Summary ===", flush=True)
    print(f"Total rows (coach-club-season): {summary.total_rows}", flush=True)
    print(f"Unique coaches:                 {summary.unique_coaches}", flush=True)
    print(
        f"Matches processed:              {summary.total_matches_processed} "
        f"(from {summary.unique_fixtures_loaded} unique fixtures)",
        flush=True,
    )
    print(
        f"xG coverage (rows):             {summary.rows_with_xg}/{summary.total_rows} "
        f"({summary.rows_xg_coverage_pct:.2f}%)",
        flush=True,
    )
    print(
        f"xG coverage (matches):          {summary.matches_with_xg}/{summary.total_matches_processed} "
        f"({summary.matches_xg_coverage_pct:.2f}%)",
        flush=True,
    )
    elo_label = "skipped" if args.skip_elo else (
        f"{summary.elo_matched_rows}/{summary.total_rows} ({summary.elo_match_rate_pct:.2f}%)"
    )
    print(f"ClubElo match rate:             {elo_label}", flush=True)
    print(
        f"Output CSV:                     {summary.out_file} ({_format_bytes(summary.out_file_bytes)})",
        flush=True,
    )
    if summary.gz_file is not None:
        print(
            f"Output GZ:                      {summary.gz_file} ({_format_bytes(summary.gz_file_bytes)})",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
