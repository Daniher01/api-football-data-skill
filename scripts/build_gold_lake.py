#!/usr/bin/env python3
"""Zero-dependency offline Bronze -> Gold consolidator for API-Football v3 data lake."""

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

from scripts.aggregator import (
    BY_SEASON_COLUMNS,
    aggregate_by_season,
    extract_competition_rows,
    get_primary_league_map,
    infer_current_season,
)
from scripts.clubelo import ClubEloClient
from scripts.raw_store import DEFAULT_RAW_DIR
from scripts.sofascore_advanced import (
    ADVANCED_SILVER_COLUMNS,
    load_sofascore_advanced_index,
)
from scripts.sofascore_supplement import load_sofascore_supplement_rows
from scripts.transfermarkt import TransfermarktClient


DEFAULT_OUT_FILE = Path("data_lake") / "gold" / "player_season_club.csv"
DEFAULT_CONFIG_PATH = Path("config") / "competitions.json"


@dataclass
class BuildSummary:
    """Quality report summary returned by build_gold_lake."""

    total_rows: int
    unique_players: int
    in_current_season_players: int
    in_current_season_rows: int
    seasons_covered: list[int]
    elo_matched_rows: int
    elo_match_rate_pct: float
    tm_matched_rows: int
    tm_match_rate_pct: float
    out_file: Path
    out_file_bytes: int
    adv_matched_rows: int = 0
    adv_xg_rows: int = 0
    adv_seasons: tuple[int, ...] = ()


def _read_json(path: Path) -> Any | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[warn] Skipping unreadable JSON {path}: {exc}", file=sys.stderr)
        return None


def _parse_int_prefix(name: str, prefix: str) -> int | None:
    if not name.startswith(prefix):
        return None
    tail = name[len(prefix):]
    head = tail.split("_", 1)[0]
    return int(head) if head.isdigit() else None


def _safe_int(value: Any) -> int | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def resolve_active_season(config_path: Path | None, override: int | None = None) -> int:
    """Resolve active_season from CLI override, config/competitions.json, or system calendar."""
    if override is not None:
        return int(override)
    if config_path is not None and config_path.is_file():
        data = _read_json(config_path)
        if isinstance(data, dict):
            raw_active = _safe_int(data.get("active_season"))
            if raw_active is not None:
                return raw_active
    return infer_current_season()


def _iter_player_stat_files(raw_dir: Path) -> list[tuple[int, Path]]:
    """Discover all bulk page_*.json and individual players/*/stats.json files under raw_dir."""
    files: list[tuple[int, Path]] = []
    if not raw_dir.is_dir():
        return files

    for season_dir in sorted(raw_dir.glob("season=*")):
        if not season_dir.is_dir():
            continue
        season = _parse_int_prefix(season_dir.name, "season=")
        if season is None:
            continue

        # Bulk league harvest pages
        for page_path in sorted(season_dir.glob("league=*/players_pages/page_*.json")):
            if page_path.is_file():
                files.append((season, page_path))

        # Single-player stats files (from fetch_player_history.py)
        for stats_path in sorted(season_dir.glob("league=*/club=*/players/*/stats.json")):
            if stats_path.is_file():
                files.append((season, stats_path))

    return files


def load_deduplicated_competition_rows(
    raw_dir: Path,
) -> dict[int, list[dict[str, Any]]]:
    """Stream all Bronze player JSONs and deduplicate by (player_id, season, team_id, league_id)."""
    dedup: dict[tuple[int, int, int, int | str], dict[str, Any]] = {}

    for dir_season, path in _iter_player_stat_files(raw_dir):
        payload = _read_json(path)
        if payload is None:
            continue

        if isinstance(payload, dict):
            response = payload.get("response")
        elif isinstance(payload, list):
            response = payload
        else:
            continue

        if not isinstance(response, list) or not response:
            continue

        rows = extract_competition_rows({dir_season: response}, include_international=False)
        for row in rows:
            pid = _safe_int(row.get("player_id_identity"))
            tid = _safe_int(row.get("team_id_identity"))
            season_val = _safe_int(row.get("season_identity"))
            if pid is None or tid is None or season_val is None:
                continue

            lid = _safe_int(row.get("league_id_identity"))
            league_key: int | str = lid if lid is not None else (row.get("league_name_identity") or "").lower()
            key = (pid, season_val, tid, league_key)

            existing = dedup.get(key)
            if existing is None:
                dedup[key] = row
            else:
                # Prefer the record with richer participation if a duplicate exists across sources
                existing_rank = (existing["minutes_participation"], existing["appearances_participation"])
                new_rank = (row["minutes_participation"], row["appearances_participation"])
                if new_rank > existing_rank:
                    dedup[key] = row

    # Complementary Sofascore supplement (strictly for sparse API-Football league-seasons < 50 rows)
    sofa_rows, sofa_summary = load_sofascore_supplement_rows(raw_dir, dedup)
    if sofa_rows:
        print(
            f"Sofascore supplement merged: {sofa_summary['rows_added']} rows across "
            f"{sofa_summary['leagues_loaded']} sparse leagues "
            f"(clubs matched: {sofa_summary['clubs_matched']}, new: {sofa_summary['clubs_new']}; "
            f"players matched: {sofa_summary['players_matched']}, new: {sofa_summary['players_new']})"
        )
        for row in sofa_rows:
            pid = _safe_int(row.get("player_id_identity"))
            tid = _safe_int(row.get("team_id_identity"))
            season_val = _safe_int(row.get("season_identity"))
            lid = _safe_int(row.get("league_id_identity"))
            if pid is None or tid is None or season_val is None or lid is None:
                continue
            key = (pid, season_val, tid, lid)
            existing = dedup.get(key)
            if existing is None or (
                row["minutes_participation"],
                row["appearances_participation"],
            ) > (
                existing["minutes_participation"],
                existing["appearances_participation"],
            ):
                dedup[key] = row

    by_player: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for (pid, _season, _tid, _lkey), row in dedup.items():
        by_player[pid].append(row)

    return by_player


def load_injuries_index(
    raw_dir: Path,
) -> tuple[dict[tuple[int, int], list[dict[str, Any]]], set[int]]:
    """Index Bronze injury records by (player_id, season), deduplicated by (player_id, fixture_id)."""
    injuries_by_player_season: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    seasons_with_injuries: set[int] = set()
    seen_player_fixtures: set[tuple[int, Any]] = set()

    if not raw_dir.is_dir():
        return injuries_by_player_season, seasons_with_injuries

    for season_dir in sorted(raw_dir.glob("season=*")):
        if not season_dir.is_dir():
            continue
        dir_season = _parse_int_prefix(season_dir.name, "season=")
        if dir_season is None:
            continue

        injury_files = sorted(season_dir.glob("league=*/injuries.json")) + sorted(
            season_dir.glob("league=*/club=*/players/*/injuries.json")
        )
        for inj_path in injury_files:
            if not inj_path.is_file():
                continue
            payload = _read_json(inj_path)
            if payload is None:
                continue

            seasons_with_injuries.add(dir_season)
            response = payload.get("response") if isinstance(payload, dict) else payload
            if not isinstance(response, list):
                continue

            for rec in response:
                if not isinstance(rec, dict):
                    continue
                player_obj = rec.get("player") or {}
                pid = _safe_int(player_obj.get("id"))
                if pid is None and isinstance(payload, dict):
                    pid = _safe_int(payload.get("player_id"))
                if pid is None:
                    continue

                league_obj = rec.get("league") or {}
                rec_season = _safe_int(league_obj.get("season")) or dir_season

                fixture_obj = rec.get("fixture") or {}
                fixture_id = fixture_obj.get("id")
                if fixture_id is not None:
                    dedup_key: tuple[int, Any] = (pid, fixture_id)
                else:
                    team_id = _safe_int((rec.get("team") or {}).get("id"))
                    dedup_key = (
                        pid,
                        (
                            rec_season,
                            team_id,
                            str(fixture_obj.get("date") or ""),
                            str(player_obj.get("reason") or ""),
                        ),
                    )

                if dedup_key in seen_player_fixtures:
                    continue
                seen_player_fixtures.add(dedup_key)
                injuries_by_player_season[(pid, rec_season)].append(rec)

    return injuries_by_player_season, seasons_with_injuries


def load_team_statistics_index(
    raw_dir: Path,
) -> dict[tuple[int, int, int], dict[str, Any]]:
    """Index Bronze team_statistics.json payloads by (season, league_id, team_id)."""
    index: dict[tuple[int, int, int], dict[str, Any]] = {}
    if not raw_dir.is_dir():
        return index

    for stats_path in sorted(raw_dir.glob("season=*/league=*/club=*/team_statistics.json")):
        if not stats_path.is_file():
            continue
        club_dir = stats_path.parent
        league_dir = club_dir.parent
        season_dir = league_dir.parent

        season = _parse_int_prefix(season_dir.name, "season=")
        league_id = _parse_int_prefix(league_dir.name, "league=")
        team_id = _parse_int_prefix(club_dir.name, "club=")
        if season is None or league_id is None or team_id is None:
            continue

        payload = _read_json(stats_path)
        if not isinstance(payload, dict):
            continue

        resp = payload.get("response") if "response" in payload else payload
        if isinstance(resp, dict) and resp:
            index[(season, league_id, team_id)] = resp

    return index


def _format_bytes(size: int) -> str:
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    return f"{size / (1024 * 1024):.2f} MB"


def _synthesize_missing_team_statistics(
    raw_dir: Path,
    comp_rows_by_player: dict[int, list[dict[str, Any]]],
    team_stats_index: dict[tuple[int, int, int], dict[str, Any]],
) -> int:
    """Populate fallback team_statistics entries from Bronze standings.json + squad totals.

    Used when a league-season (e.g. Sofascore-supplemented 2026 leagues) lacks per-club
    `team_statistics.json` from API-Football, so `club_context` and `club_share` metrics
    (`% minutos del club`, `% goles del club`, `% tarjetas del club`) remain populated.
    """
    # 1. Load standings.json indexed by (season, league_id, team_id)
    standings_by_key: dict[tuple[int, int, int], dict[str, int]] = {}
    if raw_dir.is_dir():
        for st_path in sorted(raw_dir.glob("season=*/league=*/standings.json")):
            if not st_path.is_file():
                continue
            league_dir = st_path.parent
            season_dir = league_dir.parent
            season = _parse_int_prefix(season_dir.name, "season=")
            league_id = _parse_int_prefix(league_dir.name, "league=")
            if season is None or league_id is None:
                continue
            payload = _read_json(st_path)
            if not isinstance(payload, dict):
                continue
            for item in payload.get("response") or []:
                league_obj = (item or {}).get("league") or {}
                for group in league_obj.get("standings") or []:
                    if not isinstance(group, list):
                        continue
                    for entry in group:
                        tid = _safe_int(((entry or {}).get("team") or {}).get("id"))
                        if tid is None:
                            continue
                        all_blk = (entry or {}).get("all") or {}
                        played = _safe_int(all_blk.get("played")) or 0
                        wins = _safe_int(all_blk.get("win")) or 0
                        goals_blk = all_blk.get("goals") or {}
                        gf = _safe_int(goals_blk.get("for")) or 0
                        ga = _safe_int(goals_blk.get("against")) or 0
                        key = (season, league_id, tid)
                        # Some leagues split Apertura/Clausura into multiple standings tables; keep highest played
                        prev = standings_by_key.get(key)
                        if prev is None or played > prev["played"]:
                            standings_by_key[key] = {
                                "played": played,
                                "wins": wins,
                                "gf": gf,
                                "ga": ga,
                            }

    # 2. Aggregate squad totals per (season, league_id, team_id) for missing keys
    squad_totals: dict[tuple[int, int, int], dict[str, int]] = defaultdict(
        lambda: {"max_apps": 0, "goals": 0, "yellow": 0, "red": 0}
    )
    for rows in comp_rows_by_player.values():
        for row in rows:
            season = _safe_int(row.get("season_identity"))
            lid = _safe_int(row.get("league_id_identity"))
            tid = _safe_int(row.get("team_id_identity"))
            if season is None or lid is None or tid is None:
                continue
            key = (season, lid, tid)
            if key in team_stats_index:
                continue
            acc = squad_totals[key]
            apps = int(row.get("appearances_participation") or 0)
            if apps > acc["max_apps"]:
                acc["max_apps"] = apps
            acc["goals"] += int(row.get("goals_offensive") or 0)
            acc["yellow"] += int(row.get("yellow_cards_defensive") or 0) + int(
                row.get("yellowred_cards_defensive") or 0
            )
            acc["red"] += int(row.get("red_cards_defensive") or 0)

    added = 0
    for key, acc in squad_totals.items():
        st = standings_by_key.get(key)
        played = max(st["played"] if st else 0, acc["max_apps"])
        if played <= 0:
            continue
        wins = st["wins"] if st else 0
        gf = max(st["gf"] if st else 0, acc["goals"])
        ga = st["ga"] if st else 0
        team_stats_index[key] = {
            "fixtures": {
                "played": {"total": played},
                "wins": {"total": wins},
            },
            "goals": {
                "for": {"total": {"total": gf}},
                "against": {"total": {"total": ga}},
            },
            "cards": {
                "yellow": {"0-15": {"total": acc["yellow"]}},
                "red": {"0-15": {"total": acc["red"]}},
            },
        }
        added += 1

    return added


def build_gold_lake(
    raw_dir: Path = DEFAULT_RAW_DIR,
    out_file: Path = DEFAULT_OUT_FILE,
    config_path: Path | None = DEFAULT_CONFIG_PATH,
    active_season: int | None = None,
    skip_elo: bool = False,
    elo_cache_dir: Path | None = None,
    skip_transfermarkt: bool = False,
    transfermarkt_offline: bool = False,
    transfermarkt_dir: Path | None = None,
    skip_advanced: bool = False,
    advanced_seasons: set[int] | None = None,
) -> BuildSummary:
    """Consolidate Bronze raw JSONs into the single master Gold CSV atomically."""
    raw_dir = Path(raw_dir)
    out_file = Path(out_file)
    resolved_active_season = resolve_active_season(config_path=config_path, override=active_season)

    comp_rows_by_player = load_deduplicated_competition_rows(raw_dir)
    injuries_index, seasons_with_injuries = load_injuries_index(raw_dir)
    team_stats_index = load_team_statistics_index(raw_dir)
    _synthesize_missing_team_statistics(raw_dir, comp_rows_by_player, team_stats_index)

    # Compute global last_season_seen per player across ALL competition/season records
    last_season_by_player: dict[int, int] = {
        pid: max(r["season_identity"] for r in rows)
        for pid, rows in comp_rows_by_player.items()
        if rows
    }

    elo_client: ClubEloClient | None = None
    if not skip_elo:
        if elo_cache_dir is not None:
            elo_client = ClubEloClient(cache_dir=elo_cache_dir, use_cache=True, offline=True)
        else:
            elo_client = ClubEloClient(use_cache=True, offline=True)
    elo_lookup_cache: dict[tuple[int, int], dict[str, float | None]] = {}

    tm_client: TransfermarktClient | None = None
    if not skip_transfermarkt:
        tm_client = TransfermarktClient(
            data_dir=transfermarkt_dir,
            raw_dir=raw_dir if transfermarkt_dir is None else None,
            allow_download=not transfermarkt_offline,
            offline=transfermarkt_offline,
        )
        tm_client.ensure_loaded()

    advanced_index: dict[tuple[int, int, int], dict[str, float | None]] = {}
    advanced_stats: dict[str, Any] = {"seasons_applied": []}
    if not skip_advanced:
        advanced_index, advanced_stats = load_sofascore_advanced_index(
            raw_dir,
            comp_rows_by_player,
            allowed_seasons=advanced_seasons,
        )

    silver_columns = list(BY_SEASON_COLUMNS) + list(ADVANCED_SILVER_COLUMNS)

    out_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_file.with_name(f".{out_file.name}.{os.getpid()}.tmp")

    total_rows = 0
    in_current_season_rows = 0
    unique_players_set: set[int] = set()
    in_current_season_players_set: set[int] = set()
    seasons_seen: set[int] = set()
    elo_matched_rows = 0
    tm_matched_rows = 0
    adv_matched_rows = 0
    adv_xg_rows = 0

    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=silver_columns, extrasaction="ignore")
            writer.writeheader()

            for pid in sorted(comp_rows_by_player.keys()):
                player_comp_rows = comp_rows_by_player[pid]
                player_seasons = {r["season_identity"] for r in player_comp_rows}

                # Build per-player injuries map
                player_injuries: dict[int, list[dict[str, Any]]] | None = None
                if seasons_with_injuries:
                    player_injuries = {}
                    for season_val in player_seasons:
                        if (pid, season_val) in injuries_index:
                            player_injuries[season_val] = injuries_index[(pid, season_val)]
                        elif season_val in seasons_with_injuries:
                            player_injuries[season_val] = []

                # Build per-player team_statistics map scoped to each (season, team_id)'s primary league
                primary_league_map = get_primary_league_map(player_comp_rows)
                player_team_stats: dict[tuple[int, int], dict[str, Any]] = {}
                for (season_val, team_id), (league_id, _league_name) in primary_league_map.items():
                    if league_id is None:
                        continue
                    tstats = team_stats_index.get((season_val, league_id, team_id))
                    if tstats is not None:
                        player_team_stats[(season_val, team_id)] = tstats

                # Build per-player ClubElo map using shared (season, team_id) cache
                player_elo: dict[tuple[int, int], dict[str, float | None]] = {}
                if elo_client is not None:
                    for row in player_comp_rows:
                        pair = (row["season_identity"], row["team_id_identity"])
                        if pair not in elo_lookup_cache:
                            elo_lookup_cache[pair] = elo_client.lookup_team_elo(
                                team_name=row["team_name_identity"],
                                season=row["season_identity"],
                            )
                        player_elo[pair] = elo_lookup_cache[pair]

                # Build per-player Transfermarkt map keyed by (player_id, team_id, season)
                player_market: dict[tuple[int, int, int], dict[str, Any]] = {}
                if tm_client is not None:
                    for row in player_comp_rows:
                        record_key = (pid, row["team_id_identity"], row["season_identity"])
                        if record_key not in player_market:
                            player_market[record_key] = tm_client.lookup_player_season(
                                player_name=row["player_name_identity"],
                                birth_date=row["birth_date_identity"],
                                team_name=row["team_name_identity"],
                                season=row["season_identity"],
                            )

                season_rows = aggregate_by_season(
                    comp_rows=player_comp_rows,
                    injuries_by_season=player_injuries,
                    team_stats_by_key=player_team_stats or None,
                    elo_by_key=player_elo or None,
                    current_season=resolved_active_season,
                    last_season_by_player=last_season_by_player,
                    market_by_record=player_market or None,
                )

                for out_row in season_rows:
                    adv_rec = advanced_index.get(
                        (pid, out_row["team_id_identity"], out_row["season_identity"])
                    )
                    if adv_rec is not None:
                        out_row.update(adv_rec)
                        adv_matched_rows += 1
                        if adv_rec.get("xg_p90_advanced") is not None:
                            adv_xg_rows += 1
                    writer.writerow(
                        {col: ("" if out_row.get(col) is None else out_row.get(col)) for col in silver_columns}
                    )
                    total_rows += 1
                    unique_players_set.add(pid)
                    seasons_seen.add(out_row["season_identity"])
                    if out_row.get("team_elo_elo") is not None:
                        elo_matched_rows += 1
                    if (
                        out_row.get("market_value_eur_market") is not None
                        or out_row.get("sub_position_identity") is not None
                        or out_row.get("preferred_foot_identity") not in (None, "", "unknown")
                        or out_row.get("contract_expiration_date_market") is not None
                    ):
                        tm_matched_rows += 1
                    if out_row.get("is_current_season_identity") is True:
                        in_current_season_rows += 1
                        in_current_season_players_set.add(pid)

        os.replace(tmp_path, out_file)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise

    out_bytes = out_file.stat().st_size if out_file.is_file() else 0
    elo_rate = round((elo_matched_rows / total_rows) * 100.0, 2) if total_rows > 0 else 0.0
    tm_rate = round((tm_matched_rows / total_rows) * 100.0, 2) if total_rows > 0 else 0.0

    return BuildSummary(
        total_rows=total_rows,
        unique_players=len(unique_players_set),
        in_current_season_players=len(in_current_season_players_set),
        in_current_season_rows=in_current_season_rows,
        seasons_covered=sorted(seasons_seen),
        elo_matched_rows=elo_matched_rows,
        elo_match_rate_pct=elo_rate,
        tm_matched_rows=tm_matched_rows,
        tm_match_rate_pct=tm_rate,
        out_file=out_file,
        out_file_bytes=out_bytes,
        adv_matched_rows=adv_matched_rows,
        adv_xg_rows=adv_xg_rows,
        adv_seasons=tuple(advanced_stats.get("seasons_applied") or ()),
    )


def print_quality_report(summary: BuildSummary, active_season: int) -> None:
    """Print a concise Gold layer quality report to stdout."""
    seasons_str = (
        ", ".join(str(s) for s in summary.seasons_covered)
        if summary.seasons_covered
        else "none"
    )
    print(
        f"Gold lake built: {summary.out_file} ({_format_bytes(summary.out_file_bytes)})\n"
        f"  - Active season: {active_season} ({active_season}-{active_season + 1})\n"
        f"  - Rows: {summary.total_rows} | Unique players: {summary.unique_players} | "
        f"In current season: {summary.in_current_season_players} players ({summary.in_current_season_rows} rows)\n"
        f"  - Seasons covered: {seasons_str}\n"
        f"  - ClubElo match rate: {summary.elo_match_rate_pct:.2f}% "
        f"({summary.elo_matched_rows}/{summary.total_rows} rows)\n"
        f"  - Transfermarkt match rate: {summary.tm_match_rate_pct:.2f}% "
        f"({summary.tm_matched_rows}/{summary.total_rows} rows)\n"
        f"  - Sofascore Nivel 1 advanced: {summary.adv_matched_rows} rows enriched "
        f"(xG={summary.adv_xg_rows}, seasons={list(summary.adv_seasons)})",
        flush=True,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Offline Bronze -> Gold consolidator producing player_season_club.csv (102 columns).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help="Bronze raw data lake root directory (default: data_lake/raw).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help="Gold master CSV output path (default: data_lake/gold/player_season_club.csv).",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to competitions JSON config for active_season (default: config/competitions.json).",
    )
    parser.add_argument(
        "--active-season",
        type=int,
        default=None,
        help="Optional active season start year override (e.g. 2026).",
    )
    parser.add_argument(
        "--skip-elo",
        action="store_true",
        help="Skip offline ClubElo enrichment.",
    )
    parser.add_argument(
        "--skip-transfermarkt",
        action="store_true",
        help="Skip offline Transfermarkt enrichment.",
    )
    parser.add_argument(
        "--transfermarkt-offline",
        action="store_true",
        help="Do not download Transfermarkt datasets if missing locally.",
    )
    parser.add_argument(
        "--skip-advanced",
        action="store_true",
        help="Skip Sofascore Nivel 1 advanced stats enrichment.",
    )
    parser.add_argument(
        "--advanced-seasons",
        type=str,
        default=None,
        help="Comma-separated seasons to enrich from _sofascore_advanced (e.g. '2026'). Default: all available.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    adv_seasons: set[int] | None = None
    if args.advanced_seasons:
        adv_seasons = {
            int(part.strip())
            for part in args.advanced_seasons.split(",")
            if part.strip().isdigit()
        }

    resolved_active = resolve_active_season(config_path=args.config, override=args.active_season)
    summary = build_gold_lake(
        raw_dir=args.raw_dir,
        out_file=args.out_file,
        config_path=args.config,
        active_season=resolved_active,
        skip_elo=args.skip_elo,
        skip_transfermarkt=args.skip_transfermarkt,
        transfermarkt_offline=args.transfermarkt_offline,
        skip_advanced=args.skip_advanced,
        advanced_seasons=adv_seasons,
    )
    print_quality_report(summary, active_season=resolved_active)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
