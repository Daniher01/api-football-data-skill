#!/usr/bin/env python3
"""Zero-dependency offline Bronze + Silver -> Silver/Gold club_season_style pipeline.

Reads:
  - Bronze raw/season=*/league=*/standings.json
  - Bronze raw/season=*/league=*/club=*/team_statistics.json
  - Silver silver/player_season_club.csv(.gz)

Produces:
  - Silver club_season_style.csv(.gz) (30 factual columns)
  - Gold club_season_style_gold.csv(.gz) (47 columns: 30 Silver + 16 percentiles + style_tags)
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.build_gold_layer import (
    CohortStats,
    _format_bytes,
    _gzip_file_atomic,
    _open_csv_read,
    compute_cohort_stats,
    compute_midpoint_percentile,
    invert_metric,
    parse_float,
)
from scripts.raw_store import DEFAULT_RAW_DIR


DEFAULT_SILVER_PLAYERS = Path("data_lake") / "silver" / "player_season_club.csv"
DEFAULT_SILVER_OUT = Path("data_lake") / "silver" / "club_season_style.csv"
DEFAULT_GOLD_OUT = Path("data_lake") / "gold" / "club_season_style_gold.csv"
MIN_LEAGUE_COHORT = 8
MAX_STYLE_TAGS = 4

SILVER_CLUB_STYLE_COLUMNS: list[str] = [
    "club_season_id",
    "team_id",
    "team_name",
    "league_id",
    "league_name",
    "league_country",
    "season",
    "primary_formation",
    "matches_played",
    "league_clubs_count",
    "league_rank",
    "points",
    "points_pg",
    "goal_diff",
    "table_tier",
    "win_rate_pct",
    "goals_for_pg",
    "goals_against_pg",
    "clean_sheet_pct",
    "failed_to_score_pct",
    "team_elo",
    "league_avg_elo",
    "team_vs_league_elo_diff",
    "passes_pg",
    "key_passes_pg",
    "shots_pg",
    "dribbles_success_pg",
    "defensive_actions_pg",
    "fouls_committed_pg",
    "cards_pg",
]

# (output_prefix, source_silver_col, invert)
GOLD_PERCENTILE_SPECS: tuple[tuple[str, str, bool], ...] = (
    ("passes_pg", "passes_pg", False),
    ("key_passes_pg", "key_passes_pg", False),
    ("shots_pg", "shots_pg", False),
    ("dribbles_success_pg", "dribbles_success_pg", False),
    ("defensive_actions_pg", "defensive_actions_pg", False),
    ("fouls_committed_pg", "fouls_committed_pg", False),
    ("goals_for_pg", "goals_for_pg", False),
    ("goals_against_inv_pg", "goals_against_pg", True),
)

GOLD_PERCENTILE_COLUMNS: list[str] = [
    col
    for prefix, _src, _inv in GOLD_PERCENTILE_SPECS
    for col in (f"{prefix}_pctl_league", f"{prefix}_pctl_global")
]

GOLD_CLUB_STYLE_COLUMNS: list[str] = (
    SILVER_CLUB_STYLE_COLUMNS + GOLD_PERCENTILE_COLUMNS + ["style_tags"]
)

# (pctl_column, direction, threshold, spanish_tag)
STYLE_TAG_RULES: tuple[tuple[str, str, float, str], ...] = (
    ("passes_pg_pctl_league", ">=", 75.0, "Dominio asociativo"),
    ("passes_pg_pctl_league", "<=", 25.0, "Juego directo"),
    ("shots_pg_pctl_league", ">=", 75.0, "Alto volumen ofensivo"),
    ("dribbles_success_pg_pctl_league", ">=", 75.0, "Desequilibrio 1v1"),
    ("goals_against_inv_pg_pctl_league", ">=", 75.0, "Solidez defensiva"),
    ("defensive_actions_pg_pctl_league", ">=", 75.0, "Alta presión defensiva"),
    ("fouls_committed_pg_pctl_league", ">=", 75.0, "Juego físico"),
)

# (silver_player_column, output_pg_column)
PLAYER_AGG_METRICS: tuple[tuple[str, str], ...] = (
    ("passes_total_offensive", "passes_pg"),
    ("passes_key_offensive", "key_passes_pg"),
    ("shots_total_offensive", "shots_pg"),
    ("dribbles_success_offensive", "dribbles_success_pg"),
    ("defensive_actions_defensive", "defensive_actions_pg"),
    ("fouls_committed_defensive", "fouls_committed_pg"),
)


@dataclass
class ClubStyleBuildSummary:
    """Summary metrics returned by build_club_style_datasets."""

    total_rows: int
    standings_matched_rows: int
    team_stats_matched_rows: int
    silver_columns: int
    gold_columns: int
    silver_out: Path
    silver_bytes: int
    gold_out: Path
    gold_bytes: int
    silver_gz: Path | None = None
    silver_gz_bytes: int | None = None
    gold_gz: Path | None = None
    gold_gz_bytes: int | None = None


def _to_int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def _pct(numerator: int | None, denominator: int | None) -> float | None:
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return round((numerator / denominator) * 100.0, 2)


def classify_table_tier(rank: int | None, total_teams: int | None) -> str | None:
    """Classify club league standing into a normalized table tier."""
    if rank is None or total_teams is None or rank <= 0 or total_teams <= 0:
        return None
    ratio = rank / total_teams
    if rank <= 3 or ratio <= 0.18:
        return "title_contender"
    if ratio <= 0.50:
        return "upper_half"
    if ratio <= 0.80:
        return "lower_half"
    return "relegation_zone"


def _parse_standings_tables(standings_node: Any) -> list[list[dict[str, Any]]]:
    """Normalize API-Football league.standings into a list of group tables."""
    if not isinstance(standings_node, list) or not standings_node:
        return []
    if all(isinstance(item, dict) for item in standings_node):
        return [standings_node]
    tables: list[list[dict[str, Any]]] = []
    for group in standings_node:
        if isinstance(group, list):
            rows = [entry for entry in group if isinstance(entry, dict)]
            if rows:
                tables.append(rows)
    return tables


def extract_standings_from_payload(
    payload: dict[str, Any],
    fallback_league_id: int | None = None,
    fallback_season: int | None = None,
) -> dict[tuple[int, int, int], dict[str, Any]]:
    """Extract per-(team_id, league_id, season) standings from a /standings payload.

    Handles multi-group/conference/stage tables by selecting the highest-priority
    row per team based on (matches played desc, table size desc, points desc, rank asc).
    """
    best_by_key: dict[tuple[int, int, int], tuple[tuple[int, int, int, int], dict[str, Any]]] = {}

    response = payload.get("response")
    if not isinstance(response, list):
        return {}

    for wrapper in response:
        if not isinstance(wrapper, dict):
            continue
        league_obj = wrapper.get("league")
        if not isinstance(league_obj, dict):
            continue
        league_id = _to_int_or_none(league_obj.get("id")) or fallback_league_id
        season = _to_int_or_none(league_obj.get("season")) or fallback_season
        if league_id is None or season is None:
            continue

        league_name = str(league_obj.get("name") or "").strip() or None
        league_country = str(league_obj.get("country") or "").strip() or None

        tables = _parse_standings_tables(league_obj.get("standings"))
        for table_rows in tables:
            valid_entries = [
                row
                for row in table_rows
                if isinstance(row.get("team"), dict)
                and _to_int_or_none(row["team"].get("id")) is not None
            ]
            total_teams = len(valid_entries)
            if total_teams == 0:
                continue

            for entry in valid_entries:
                team_obj = entry["team"]
                team_id = _to_int_or_none(team_obj.get("id"))
                if team_id is None:
                    continue
                team_name = str(team_obj.get("name") or "").strip() or None
                rank = _to_int_or_none(entry.get("rank"))
                points = _to_int_or_none(entry.get("points"))
                goal_diff = _to_int_or_none(entry.get("goalsDiff"))
                all_stats = entry.get("all") if isinstance(entry.get("all"), dict) else {}
                standings_played = _to_int_or_none(all_stats.get("played"))

                score = (
                    standings_played if standings_played is not None else -1,
                    total_teams,
                    points if points is not None else -9999,
                    -(rank if rank is not None else 9999),
                )
                key = (team_id, league_id, season)
                record = {
                    "league_rank": rank,
                    "points": points,
                    "goal_diff": goal_diff,
                    "standings_played": standings_played,
                    "total_teams_in_table": total_teams,
                    "team_name": team_name,
                    "league_name": league_name,
                    "league_country": league_country,
                }
                existing = best_by_key.get(key)
                if existing is None or score > existing[0]:
                    best_by_key[key] = (score, record)

    return {k: v[1] for k, v in best_by_key.items()}


def load_bronze_standings(raw_dir: Path) -> dict[tuple[int, int, int], dict[str, Any]]:
    """Scan Bronze raw_dir/season=*/league=*/standings.json and extract all standings."""
    result: dict[tuple[int, int, int], dict[str, Any]] = {}
    if not raw_dir.is_dir():
        return result

    for path in sorted(raw_dir.glob("season=*/league=*/standings.json")):
        season_part = path.parent.parent.name.removeprefix("season=")
        league_part = path.parent.name.removeprefix("league=").split("_", 1)[0]
        fallback_season = int(season_part) if season_part.isdigit() else None
        fallback_league_id = int(league_part) if league_part.isdigit() else None
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(payload, dict):
            continue
        extracted = extract_standings_from_payload(
            payload,
            fallback_league_id=fallback_league_id,
            fallback_season=fallback_season,
        )
        result.update(extracted)

    return result


def _sum_team_cards_strict(cards_obj: Any) -> int | None:
    """Sum yellow and red cards from /teams/statistics, returning None if untracked."""
    if not isinstance(cards_obj, dict):
        return None
    total = 0
    saw_numeric = False
    for color in ("yellow", "red"):
        buckets = cards_obj.get(color)
        if not isinstance(buckets, dict):
            continue
        for bucket in buckets.values():
            if not isinstance(bucket, dict):
                continue
            val = _to_int_or_none(bucket.get("total"))
            if val is not None:
                total += val
                saw_numeric = True
    return total if saw_numeric else None


def extract_team_statistics_from_payload(payload: dict[str, Any]) -> dict[str, Any] | None:
    """Extract club factual metrics from a raw /teams/statistics payload."""
    resp = payload.get("response")
    if not isinstance(resp, dict) or not resp:
        return None

    lineups = resp.get("lineups") or []
    primary_formation: str | None = None
    if isinstance(lineups, list) and lineups:
        valid_lineups = [
            item
            for item in lineups
            if isinstance(item, dict) and str(item.get("formation") or "").strip()
        ]
        if valid_lineups:
            best = max(valid_lineups, key=lambda item: _to_int_or_none(item.get("played")) or 0)
            primary_formation = str(best.get("formation")).strip() or None

    fixtures = resp.get("fixtures") if isinstance(resp.get("fixtures"), dict) else {}
    played = _to_int_or_none((fixtures.get("played") or {}).get("total"))
    wins = _to_int_or_none((fixtures.get("wins") or {}).get("total"))

    goals = resp.get("goals") if isinstance(resp.get("goals"), dict) else {}
    gf = _to_int_or_none(((goals.get("for") or {}).get("total") or {}).get("total"))
    ga = _to_int_or_none(((goals.get("against") or {}).get("total") or {}).get("total"))

    clean_sheets = _to_int_or_none((resp.get("clean_sheet") or {}).get("total"))
    failed_to_score = _to_int_or_none((resp.get("failed_to_score") or {}).get("total"))
    total_cards = _sum_team_cards_strict(resp.get("cards"))

    valid_played = played if (played is not None and played > 0) else None
    league_obj = resp.get("league") if isinstance(resp.get("league"), dict) else {}
    team_obj = resp.get("team") if isinstance(resp.get("team"), dict) else {}

    return {
        "primary_formation": primary_formation,
        "matches_played": valid_played,
        "win_rate_pct": _pct(wins, valid_played),
        "goals_for_pg": round(gf / valid_played, 2) if (gf is not None and valid_played) else None,
        "goals_against_pg": round(ga / valid_played, 2) if (ga is not None and valid_played) else None,
        "clean_sheet_pct": _pct(clean_sheets, valid_played),
        "failed_to_score_pct": _pct(failed_to_score, valid_played),
        "cards_pg": round(total_cards / valid_played, 2) if (total_cards is not None and valid_played) else None,
        "team_name": str(team_obj.get("name") or "").strip() or None,
        "league_name": str(league_obj.get("name") or "").strip() or None,
        "league_country": str(league_obj.get("country") or "").strip() or None,
    }


def load_bronze_team_statistics(raw_dir: Path) -> dict[tuple[int, int, int], dict[str, Any]]:
    """Scan Bronze raw_dir/season=*/league=*/club=*/team_statistics.json."""
    result: dict[tuple[int, int, int], dict[str, Any]] = {}
    if not raw_dir.is_dir():
        return result

    for path in sorted(raw_dir.glob("season=*/league=*/club=*/team_statistics.json")):
        season_part = path.parts[-4].removeprefix("season=")
        league_part = path.parts[-3].removeprefix("league=").split("_", 1)[0]
        team_part = path.parts[-2].removeprefix("club=").split("_", 1)[0]
        if not (season_part.isdigit() and league_part.isdigit() and team_part.isdigit()):
            continue
        key = (int(team_part), int(league_part), int(season_part))
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(payload, dict):
            continue
        extracted = extract_team_statistics_from_payload(payload)
        if extracted is not None:
            result[key] = extracted

    return result


def aggregate_silver_players_by_club(
    silver_players_path: Path,
) -> tuple[dict[tuple[int, int, int], dict[str, Any]], dict[tuple[int, int], dict[str, float]]]:
    """Aggregate Silver player_season_club rows by (team_id, primary_league_id, season).

    Returns:
      - club_agg: per-(team_id, league_id, season) sums and metadata
      - league_metric_sums: per-(league_id, season) totals for tracking-coverage detection
    """
    club_agg: dict[tuple[int, int, int], dict[str, Any]] = {}
    league_metric_sums: dict[tuple[int, int], dict[str, float]] = defaultdict(
        lambda: {src_col: 0.0 for src_col, _out in PLAYER_AGG_METRICS}
    )

    with _open_csv_read(silver_players_path) as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            team_id = _to_int_or_none(row.get("team_id_identity"))
            league_id = _to_int_or_none(row.get("primary_league_id_identity"))
            season = _to_int_or_none(row.get("season_identity"))
            if team_id is None or league_id is None or season is None:
                continue

            key = (team_id, league_id, season)
            bucket = club_agg.get(key)
            if bucket is None:
                bucket = {
                    "team_id": team_id,
                    "league_id": league_id,
                    "season": season,
                    "team_name": None,
                    "league_name": None,
                    "league_country": None,
                    "team_elo": None,
                    "league_avg_elo": None,
                    "team_vs_league_elo_diff": None,
                    "fallback_formation": None,
                    "fallback_matches": None,
                    "fallback_win_rate_pct": None,
                    "fallback_goals_for_pg": None,
                    "fallback_goals_against_pg": None,
                    "fallback_clean_sheet_pct": None,
                    "sums": {src_col: 0.0 for src_col, _out in PLAYER_AGG_METRICS},
                }
                club_agg[key] = bucket

            if bucket["team_name"] is None:
                val = (row.get("team_name_identity") or "").strip()
                if val:
                    bucket["team_name"] = val
            if bucket["league_name"] is None:
                val = (row.get("primary_league_identity") or "").strip()
                if val:
                    bucket["league_name"] = val
            if bucket["league_country"] is None:
                val = (row.get("primary_league_country_identity") or "").strip()
                if val:
                    bucket["league_country"] = val

            for target_key, csv_col in (
                ("team_elo", "team_elo_elo"),
                ("league_avg_elo", "league_avg_elo_elo"),
                ("team_vs_league_elo_diff", "team_vs_league_elo_diff_elo"),
                ("fallback_win_rate_pct", "win_rate_pct_club_context"),
                ("fallback_goals_for_pg", "goals_for_pg_club_context"),
                ("fallback_goals_against_pg", "goals_against_pg_club_context"),
                ("fallback_clean_sheet_pct", "clean_sheet_pct_club_context"),
            ):
                if bucket[target_key] is None:
                    parsed = parse_float(row.get(csv_col))
                    if parsed is not None:
                        bucket[target_key] = parsed

            if bucket["fallback_formation"] is None:
                val = (row.get("primary_formation_club_context") or "").strip()
                if val:
                    bucket["fallback_formation"] = val
            if bucket["fallback_matches"] is None:
                m_val = _to_int_or_none(row.get("matches_club_context"))
                if m_val is not None and m_val > 0:
                    bucket["fallback_matches"] = m_val

            league_key = (league_id, season)
            for src_col, _out_col in PLAYER_AGG_METRICS:
                val = parse_float(row.get(src_col))
                if val is not None and val > 0:
                    bucket["sums"][src_col] += val
                    league_metric_sums[league_key][src_col] += val

    return club_agg, dict(league_metric_sums)


def infer_style_tags(gold_row: dict[str, Any], max_tags: int = MAX_STYLE_TAGS) -> str:
    """Infer up to max_tags deterministic neutral Spanish style tags from vs. Liga percentiles."""
    triggered: list[tuple[float, int, str]] = []
    for idx, (col, direction, threshold, tag) in enumerate(STYLE_TAG_RULES):
        val = gold_row.get(col)
        if val is None:
            continue
        if direction == ">=" and val >= threshold:
            # Rank by how extreme the percentile is (higher = stronger signal)
            strength = float(val) - 50.0
            triggered.append((strength, -idx, tag))
        elif direction == "<=" and val <= threshold:
            strength = 50.0 - float(val)
            triggered.append((strength, -idx, tag))

    if not triggered:
        return ""

    # Select top max_tags by extremity, then preserve canonical rule order
    if len(triggered) > max_tags:
        top = sorted(triggered, key=lambda item: (item[0], item[1]), reverse=True)[:max_tags]
        selected_indices = {-item[1] for item in top}
        ordered_tags = [
            tag
            for idx, (_col, _dir, _thr, tag) in enumerate(STYLE_TAG_RULES)
            if idx in selected_indices
        ]
    else:
        ordered_tags = [item[2] for item in triggered]

    return "; ".join(ordered_tags)


def build_silver_rows(
    club_agg: dict[tuple[int, int, int], dict[str, Any]],
    league_metric_sums: dict[tuple[int, int], dict[str, float]],
    team_stats_map: dict[tuple[int, int, int], dict[str, Any]],
    standings_map: dict[tuple[int, int, int], dict[str, Any]],
) -> tuple[list[dict[str, Any]], int, int]:
    """Assemble the 30-column Silver club_season_style rows."""
    league_clubs_counts: dict[tuple[int, int], int] = defaultdict(int)
    for _team_id, league_id, season in club_agg:
        league_clubs_counts[(league_id, season)] += 1

    silver_rows: list[dict[str, Any]] = []
    standings_matched = 0
    team_stats_matched = 0

    for key in sorted(club_agg.keys(), key=lambda k: (k[2], k[1], k[0])):
        team_id, league_id, season = key
        agg = club_agg[key]
        ts = team_stats_map.get(key)
        st = standings_map.get(key)

        if ts is not None:
            team_stats_matched += 1
        if st is not None:
            standings_matched += 1

        matches_played: int | None = None
        if ts is not None and ts.get("matches_played"):
            matches_played = ts["matches_played"]
        elif agg.get("fallback_matches"):
            matches_played = agg["fallback_matches"]
        elif st is not None and st.get("standings_played") and st["standings_played"] > 0:
            matches_played = st["standings_played"]

        league_rank = st.get("league_rank") if st else None
        points = st.get("points") if st else None
        goal_diff = st.get("goal_diff") if st else None
        total_teams_in_table = st.get("total_teams_in_table") if st else None

        points_pg = (
            round(points / matches_played, 2)
            if (points is not None and matches_played is not None and matches_played > 0)
            else None
        )
        table_tier = classify_table_tier(league_rank, total_teams_in_table)

        sums = agg["sums"]
        league_sums = league_metric_sums.get((league_id, season), {})
        passes_sum = sums["passes_total_offensive"]

        per_game_metrics: dict[str, float | None] = {}
        for src_col, out_col in PLAYER_AGG_METRICS:
            club_sum = sums[src_col]
            league_sum = league_sums.get(src_col, 0.0)
            if matches_played is None or matches_played <= 0:
                per_game_metrics[out_col] = None
            elif out_col == "passes_pg":
                per_game_metrics[out_col] = (
                    None if club_sum <= 0.0 else round(club_sum / matches_played, 2)
                )
            else:
                if club_sum <= 0.0 and (league_sum <= 0.0 or passes_sum <= 0.0):
                    per_game_metrics[out_col] = None
                else:
                    per_game_metrics[out_col] = round(club_sum / matches_played, 2)

        row: dict[str, Any] = {
            "club_season_id": f"{team_id}_{league_id}_{season}",
            "team_id": team_id,
            "team_name": (
                agg.get("team_name")
                or (ts.get("team_name") if ts else None)
                or (st.get("team_name") if st else None)
                or ""
            ),
            "league_id": league_id,
            "league_name": (
                agg.get("league_name")
                or (ts.get("league_name") if ts else None)
                or (st.get("league_name") if st else None)
                or ""
            ),
            "league_country": (
                agg.get("league_country")
                or (ts.get("league_country") if ts else None)
                or (st.get("league_country") if st else None)
                or ""
            ),
            "season": season,
            "primary_formation": (
                (ts.get("primary_formation") if ts else None)
                or agg.get("fallback_formation")
            ),
            "matches_played": matches_played,
            "league_clubs_count": league_clubs_counts[(league_id, season)],
            "league_rank": league_rank,
            "points": points,
            "points_pg": points_pg,
            "goal_diff": goal_diff,
            "table_tier": table_tier,
            "win_rate_pct": (
                ts.get("win_rate_pct")
                if (ts and ts.get("win_rate_pct") is not None)
                else agg.get("fallback_win_rate_pct")
            ),
            "goals_for_pg": (
                ts.get("goals_for_pg")
                if (ts and ts.get("goals_for_pg") is not None)
                else agg.get("fallback_goals_for_pg")
            ),
            "goals_against_pg": (
                ts.get("goals_against_pg")
                if (ts and ts.get("goals_against_pg") is not None)
                else agg.get("fallback_goals_against_pg")
            ),
            "clean_sheet_pct": (
                ts.get("clean_sheet_pct")
                if (ts and ts.get("clean_sheet_pct") is not None)
                else agg.get("fallback_clean_sheet_pct")
            ),
            "failed_to_score_pct": ts.get("failed_to_score_pct") if ts else None,
            "team_elo": agg.get("team_elo"),
            "league_avg_elo": agg.get("league_avg_elo"),
            "team_vs_league_elo_diff": agg.get("team_vs_league_elo_diff"),
            "passes_pg": per_game_metrics["passes_pg"],
            "key_passes_pg": per_game_metrics["key_passes_pg"],
            "shots_pg": per_game_metrics["shots_pg"],
            "dribbles_success_pg": per_game_metrics["dribbles_success_pg"],
            "defensive_actions_pg": per_game_metrics["defensive_actions_pg"],
            "fouls_committed_pg": per_game_metrics["fouls_committed_pg"],
            "cards_pg": ts.get("cards_pg") if ts else None,
        }
        silver_rows.append(row)

    return silver_rows, standings_matched, team_stats_matched


def build_gold_rows(
    silver_rows: list[dict[str, Any]],
    min_league_cohort: int = MIN_LEAGUE_COHORT,
) -> list[dict[str, Any]]:
    """Enrich Silver club_season_style rows with 16 percentiles + style_tags."""
    league_values: dict[tuple[int, int, str], list[float]] = defaultdict(list)
    global_values: dict[tuple[int, str], list[float]] = defaultdict(list)

    for row in silver_rows:
        league_id = row["league_id"]
        season = row["season"]
        league_clubs_count = row["league_clubs_count"] or 0
        for prefix, src_col, do_invert in GOLD_PERCENTILE_SPECS:
            raw_val = row.get(src_col)
            if raw_val is None:
                continue
            val = invert_metric(float(raw_val)) if do_invert else float(raw_val)
            if val is None:
                continue
            if league_clubs_count >= min_league_cohort:
                league_values[(league_id, season, prefix)].append(val)
            global_values[(season, prefix)].append(val)

    league_stats: dict[tuple[int, int, str], CohortStats] = {
        key: compute_cohort_stats(vals)
        for key, vals in league_values.items()
        if len(vals) >= min_league_cohort
    }
    global_stats: dict[tuple[int, str], CohortStats] = {
        key: compute_cohort_stats(vals)
        for key, vals in global_values.items()
        if vals
    }

    gold_rows: list[dict[str, Any]] = []
    for row in silver_rows:
        out = dict(row)
        league_id = row["league_id"]
        season = row["season"]

        for prefix, src_col, do_invert in GOLD_PERCENTILE_SPECS:
            raw_val = row.get(src_col)
            val = (
                invert_metric(float(raw_val))
                if (raw_val is not None and do_invert)
                else (float(raw_val) if raw_val is not None else None)
            )
            l_stats = league_stats.get((league_id, season, prefix))
            g_stats = global_stats.get((season, prefix))
            out[f"{prefix}_pctl_league"] = (
                compute_midpoint_percentile(val, l_stats)
                if (val is not None and l_stats is not None)
                else None
            )
            out[f"{prefix}_pctl_global"] = (
                compute_midpoint_percentile(val, g_stats)
                if (val is not None and g_stats is not None)
                else None
            )

        out["style_tags"] = infer_style_tags(out)
        gold_rows.append(out)

    return gold_rows


def _write_csv_atomic(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> int:
    """Atomically write rows to CSV and return byte size."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    try:
        with tmp_path.open(mode="w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                formatted = {
                    col: ("" if row.get(col) is None else row.get(col))
                    for col in columns
                }
                writer.writerow(formatted)
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path.stat().st_size


def build_club_style_datasets(
    raw_dir: Path,
    silver_players_path: Path,
    silver_out: Path,
    gold_out: Path,
    *,
    write_gzip: bool = False,
    min_league_cohort: int = MIN_LEAGUE_COHORT,
) -> ClubStyleBuildSummary:
    """Run full Silver + Gold club_season_style build."""
    standings_map = load_bronze_standings(raw_dir)
    team_stats_map = load_bronze_team_statistics(raw_dir)
    club_agg, league_metric_sums = aggregate_silver_players_by_club(silver_players_path)

    silver_rows, standings_matched, team_stats_matched = build_silver_rows(
        club_agg=club_agg,
        league_metric_sums=league_metric_sums,
        team_stats_map=team_stats_map,
        standings_map=standings_map,
    )
    gold_rows = build_gold_rows(silver_rows, min_league_cohort=min_league_cohort)

    silver_bytes = _write_csv_atomic(silver_out, SILVER_CLUB_STYLE_COLUMNS, silver_rows)
    gold_bytes = _write_csv_atomic(gold_out, GOLD_CLUB_STYLE_COLUMNS, gold_rows)

    silver_gz: Path | None = None
    silver_gz_bytes: int | None = None
    gold_gz: Path | None = None
    gold_gz_bytes: int | None = None

    if write_gzip:
        silver_gz = Path(f"{silver_out}.gz")
        silver_gz_bytes = _gzip_file_atomic(silver_out, silver_gz)
        gold_gz = Path(f"{gold_out}.gz")
        gold_gz_bytes = _gzip_file_atomic(gold_out, gold_gz)

    return ClubStyleBuildSummary(
        total_rows=len(silver_rows),
        standings_matched_rows=standings_matched,
        team_stats_matched_rows=team_stats_matched,
        silver_columns=len(SILVER_CLUB_STYLE_COLUMNS),
        gold_columns=len(GOLD_CLUB_STYLE_COLUMNS),
        silver_out=silver_out,
        silver_bytes=silver_bytes,
        gold_out=gold_out,
        gold_bytes=gold_bytes,
        silver_gz=silver_gz,
        silver_gz_bytes=silver_gz_bytes,
        gold_gz=gold_gz,
        gold_gz_bytes=gold_gz_bytes,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build Silver and Gold club_season_style datasets from Bronze + Silver.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help="Bronze raw data lake root directory (default: data_lake/raw).",
    )
    parser.add_argument(
        "--silver-players",
        type=Path,
        default=DEFAULT_SILVER_PLAYERS,
        help="Input Silver player_season_club CSV or CSV.GZ.",
    )
    parser.add_argument(
        "--silver-out",
        type=Path,
        default=DEFAULT_SILVER_OUT,
        help="Output Silver club_season_style CSV path.",
    )
    parser.add_argument(
        "--gold-out",
        type=Path,
        default=DEFAULT_GOLD_OUT,
        help="Output Gold club_season_style_gold CSV path.",
    )
    parser.add_argument(
        "--gzip",
        action="store_true",
        help="Also generate .csv.gz files alongside Silver and Gold CSV outputs.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if not args.silver_players.is_file():
        print(f"Error: Silver players file not found: {args.silver_players}", file=sys.stderr)
        return 1

    summary = build_club_style_datasets(
        raw_dir=args.raw_dir,
        silver_players_path=args.silver_players,
        silver_out=args.silver_out,
        gold_out=args.gold_out,
        write_gzip=args.gzip,
    )

    print(
        f"club_season_style built: rows={summary.total_rows} "
        f"(standings={summary.standings_matched_rows}, team_stats={summary.team_stats_matched_rows})",
        flush=True,
    )
    print(
        f"  Silver ({summary.silver_columns} cols): {summary.silver_out} ({_format_bytes(summary.silver_bytes)})",
        flush=True,
    )
    if summary.silver_gz and summary.silver_gz_bytes is not None:
        print(
            f"  Silver GZ: {summary.silver_gz} ({_format_bytes(summary.silver_gz_bytes)})",
            flush=True,
        )
    print(
        f"  Gold ({summary.gold_columns} cols): {summary.gold_out} ({_format_bytes(summary.gold_bytes)})",
        flush=True,
    )
    if summary.gold_gz and summary.gold_gz_bytes is not None:
        print(
            f"  Gold GZ: {summary.gold_gz} ({_format_bytes(summary.gold_gz_bytes)})",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
