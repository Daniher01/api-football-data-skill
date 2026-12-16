#!/usr/bin/env python3
"""Resumable /standings Bronze harvester and offline league_standings.csv(.gz) Silver builder.

Reads competition definitions from `config/competitions.json`, atomically caches
raw API-Football v3 `/standings?league={league_id}&season={season}` responses
into Bronze `raw_standings/season=<year>/league=<id>_<slug>.json`, and flattens
all multi-group standings tables into Silver `league_standings.csv` (and
optional `.csv.gz`).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.build_gold_layer import _format_bytes, _gzip_file_atomic
from scripts.client import (
    ApiFootballClient,
    ApiFootballError,
    CircuitBreakerOpenError,
    PlanRestrictionError,
    load_api_key,
)
from scripts.fetch_league_harvest import (
    DEFAULT_CONFIG_PATH,
    atomic_write_json,
    load_competitions_config,
    read_json_dict,
    resolve_seasons,
)
from scripts.raw_store import slugify


DEFAULT_SEASONS = "2023,2024,2025,2026"
DEFAULT_RAW_STANDINGS_DIR = Path("raw_standings")
DEFAULT_OUT_FILE = Path("history_coach_data") / "silver" / "league_standings.csv"
DEFAULT_DELAY_SECONDS = 0.35
DEFAULT_MIN_REMAINING_DAY = 200

STANDINGS_SILVER_COLUMNS: list[str] = [
    "season",
    "league_id",
    "league_name",
    "league_country",
    "group_name",
    "rank",
    "team_id",
    "team_name",
    "points",
    "goal_diff",
    "played",
    "wins",
    "draws",
    "losses",
    "goals_for",
    "goals_against",
    "form",
    "status",
    "description",
]

_SEASON_DIR_RE = re.compile(r"^season=(\d{4})$")
_LEAGUE_FILE_RE = re.compile(r"^league=(\d+)_")


@dataclass
class StandingsSilverSummary:
    """Quality report summary returned by build_standings_silver."""

    total_rows: int
    raw_files_loaded: int
    unique_leagues: int
    unique_seasons: int
    out_file: Path
    out_file_bytes: int
    gz_file: Path | None = None
    gz_file_bytes: int = 0


def _clean_str(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return ""
    return str(value).strip()


def _safe_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(round(value))
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            return int(round(float(text)))
        except ValueError:
            return None


def _fmt_int(value: int | None) -> str:
    return "" if value is None else str(value)


def _standings_file_path(raw_standings_dir: Path, season: int, league_id: int, league_slug: str) -> Path:
    return Path(raw_standings_dir) / f"season={season}" / f"league={league_id}_{league_slug}.json"


def _existing_standings_file(
    raw_standings_dir: Path,
    season: int,
    league_id: int,
    preferred_path: Path,
) -> Path | None:
    """Return an existing valid Bronze standings JSON path for (season, league_id) if present."""
    if read_json_dict(preferred_path) is not None:
        return preferred_path
    season_dir = Path(raw_standings_dir) / f"season={season}"
    if not season_dir.is_dir():
        return None
    for candidate in sorted(season_dir.glob(f"league={league_id}_*.json")):
        if read_json_dict(candidate) is not None:
            return candidate
    return None


def harvest_standings(
    client: ApiFootballClient,
    raw_standings_dir: Path,
    competitions: list[dict[str, Any]],
    seasons: list[int],
) -> dict[str, int]:
    """Resumably harvest /standings into Bronze season=<year>/league=<id>_<slug>.json files."""
    out_dir = Path(raw_standings_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    work_items: list[tuple[dict[str, Any], int]] = [
        (comp, season)
        for comp in competitions
        for season in seasons
    ]
    total_items = len(work_items)
    fetched = 0
    skipped = 0
    restricted = 0
    errors = 0
    requests_start = client.state.requests_made

    for idx, (comp, season) in enumerate(work_items, start=1):
        league_id = int(comp["id"])
        league_name = str(comp.get("name") or f"league-{league_id}")
        league_slug = slugify(league_name, fallback="league")
        target_path = _standings_file_path(out_dir, season, league_id, league_slug)

        if _existing_standings_file(out_dir, season, league_id, target_path) is not None:
            skipped += 1
            continue

        try:
            payload = client.get_standings(league_id=league_id, season=season)
        except PlanRestrictionError as exc:
            restricted += 1
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"plan restricted, skipped ({exc})",
                flush=True,
            )
            continue
        except CircuitBreakerOpenError:
            raise
        except ApiFootballError as exc:
            errors += 1
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"API error, skipped ({exc})",
                file=sys.stderr,
                flush=True,
            )
            continue

        atomic_write_json(target_path, payload)
        fetched += 1
        results = int(payload.get("results") or 0)
        print(
            f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
            f"standings saved (results={results}, rem_day={client.state.remaining_day})",
            flush=True,
        )

    return {
        "total": total_items,
        "fetched": fetched,
        "skipped": skipped,
        "restricted": restricted,
        "errors": errors,
        "requests_used": client.state.requests_made - requests_start,
    }


def _infer_path_metadata(path: Path) -> tuple[int | None, int | None]:
    """Extract fallback (season, league_id) from Bronze path season=<year>/league=<id>_<slug>.json."""
    season: int | None = None
    league_id: int | None = None
    season_match = _SEASON_DIR_RE.match(path.parent.name)
    if season_match:
        season = int(season_match.group(1))
    league_match = _LEAGUE_FILE_RE.match(path.name)
    if league_match:
        league_id = int(league_match.group(1))
    return season, league_id


def flatten_standings_payload(
    payload: dict[str, Any],
    *,
    fallback_season: int | None = None,
    fallback_league_id: int | None = None,
) -> list[dict[str, Any]]:
    """Flatten a single API-Football /standings JSON payload across all response items and groups."""
    rows: list[dict[str, Any]] = []
    response = payload.get("response")
    if not isinstance(response, list):
        return rows

    for item in response:
        if not isinstance(item, dict):
            continue
        league = item.get("league")
        if not isinstance(league, dict):
            continue

        league_id = _safe_int(league.get("id"))
        if league_id is None:
            league_id = fallback_league_id
        season = _safe_int(league.get("season"))
        if season is None:
            season = fallback_season
        league_name = _clean_str(league.get("name"))
        league_country = _clean_str(league.get("country"))

        standings_groups = league.get("standings")
        if not isinstance(standings_groups, list):
            continue

        for group in standings_groups:
            if isinstance(group, list):
                entries = group
            elif isinstance(group, dict):
                entries = [group]
            else:
                continue

            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                team = entry.get("team") if isinstance(entry.get("team"), dict) else {}
                all_stats = entry.get("all") if isinstance(entry.get("all"), dict) else {}
                goals_obj = all_stats.get("goals") if isinstance(all_stats.get("goals"), dict) else {}

                rows.append(
                    {
                        "season": season,
                        "league_id": league_id,
                        "league_name": league_name,
                        "league_country": league_country,
                        "group_name": _clean_str(entry.get("group")),
                        "rank": _safe_int(entry.get("rank")),
                        "team_id": _safe_int(team.get("id")),
                        "team_name": _clean_str(team.get("name")),
                        "points": _safe_int(entry.get("points")),
                        "goal_diff": _safe_int(entry.get("goalsDiff")),
                        "played": _safe_int(all_stats.get("played")),
                        "wins": _safe_int(all_stats.get("win")),
                        "draws": _safe_int(all_stats.get("draw")),
                        "losses": _safe_int(all_stats.get("lose")),
                        "goals_for": _safe_int(goals_obj.get("for")),
                        "goals_against": _safe_int(goals_obj.get("against")),
                        "form": _clean_str(entry.get("form")),
                        "status": _clean_str(entry.get("status")),
                        "description": _clean_str(entry.get("description")),
                    }
                )

    return rows


def _write_csv_atomic(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            for row in rows:
                writer.writerow({col: row.get(col, "") for col in fieldnames})
        os.replace(tmp_path, path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
    return path.stat().st_size


def build_standings_silver(
    raw_standings_dir: Path,
    out_file: Path,
    *,
    gzip_output: bool = False,
) -> StandingsSilverSummary:
    """Offline Bronze -> Silver consolidator for league_standings.csv(.gz)."""
    raw_root = Path(raw_standings_dir)
    deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
    raw_files_loaded = 0

    if raw_root.is_dir():
        json_paths = sorted(raw_root.glob("season=*/league=*.json"))
        for path in json_paths:
            payload = read_json_dict(path)
            if payload is None:
                continue
            raw_files_loaded += 1
            fb_season, fb_league_id = _infer_path_metadata(path)
            for row in flatten_standings_payload(
                payload,
                fallback_season=fb_season,
                fallback_league_id=fb_league_id,
            ):
                key = (
                    row["season"],
                    row["league_id"],
                    row["group_name"],
                    row["team_id"],
                    row["rank"],
                )
                deduped[key] = row

    sorted_rows = sorted(
        deduped.values(),
        key=lambda r: (
            r["season"] if r["season"] is not None else -1,
            r["league_id"] if r["league_id"] is not None else -1,
            r["group_name"],
            r["rank"] if r["rank"] is not None else 10**9,
            r["team_id"] if r["team_id"] is not None else -1,
        ),
    )

    serialized_rows: list[dict[str, str]] = [
        {
            "season": _fmt_int(r["season"]),
            "league_id": _fmt_int(r["league_id"]),
            "league_name": r["league_name"],
            "league_country": r["league_country"],
            "group_name": r["group_name"],
            "rank": _fmt_int(r["rank"]),
            "team_id": _fmt_int(r["team_id"]),
            "team_name": r["team_name"],
            "points": _fmt_int(r["points"]),
            "goal_diff": _fmt_int(r["goal_diff"]),
            "played": _fmt_int(r["played"]),
            "wins": _fmt_int(r["wins"]),
            "draws": _fmt_int(r["draws"]),
            "losses": _fmt_int(r["losses"]),
            "goals_for": _fmt_int(r["goals_for"]),
            "goals_against": _fmt_int(r["goals_against"]),
            "form": r["form"],
            "status": r["status"],
            "description": r["description"],
        }
        for r in sorted_rows
    ]

    out_path = Path(out_file)
    out_bytes = _write_csv_atomic(out_path, STANDINGS_SILVER_COLUMNS, serialized_rows)

    gz_path: Path | None = None
    gz_bytes = 0
    if gzip_output:
        gz_path = Path(f"{out_path}.gz")
        gz_bytes = _gzip_file_atomic(out_path, gz_path)

    unique_leagues = len({r["league_id"] for r in sorted_rows if r["league_id"] is not None})
    unique_seasons = len({r["season"] for r in sorted_rows if r["season"] is not None})

    return StandingsSilverSummary(
        total_rows=len(serialized_rows),
        raw_files_loaded=raw_files_loaded,
        unique_leagues=unique_leagues,
        unique_seasons=unique_seasons,
        out_file=out_path,
        out_file_bytes=out_bytes,
        gz_file=gz_path,
        gz_file_bytes=gz_bytes,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Resumable /standings Bronze harvester and offline "
            "Silver league_standings.csv(.gz) builder."
        ),
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help=f"Path to competitions JSON config (default: {DEFAULT_CONFIG_PATH}).",
    )
    parser.add_argument(
        "--seasons",
        type=str,
        default=DEFAULT_SEASONS,
        help=f"Comma-separated season start years (default: {DEFAULT_SEASONS}).",
    )
    parser.add_argument(
        "--raw-standings-dir",
        type=Path,
        default=DEFAULT_RAW_STANDINGS_DIR,
        help=f"Bronze raw standings directory (default: {DEFAULT_RAW_STANDINGS_DIR}).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help=f"Output Silver league_standings.csv path (default: {DEFAULT_OUT_FILE}).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_DELAY_SECONDS,
        help=f"Minimum delay in seconds between API requests (default: {DEFAULT_DELAY_SECONDS}).",
    )
    parser.add_argument(
        "--min-remaining-day",
        type=int,
        default=DEFAULT_MIN_REMAINING_DAY,
        help=f"Stop cleanly when remaining daily quota <= this value (default: {DEFAULT_MIN_REMAINING_DAY}).",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip API harvesting and build league_standings.csv purely from local Bronze files.",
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

    if not args.offline:
        try:
            default_last_n, competitions = load_competitions_config(args.config)
            seasons = resolve_seasons(args.seasons, default_last_n=default_last_n)
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            print(f"Error loading configuration/arguments: {exc}", file=sys.stderr, flush=True)
            return 1

        if not competitions:
            print("No competitions found in configuration.", file=sys.stderr, flush=True)
            return 1

        api_key = load_api_key()
        if not api_key:
            print(
                "Error: API_FOOTBALL_API_KEY / API_FOOTBALL_KEY not found in environment or .env.",
                file=sys.stderr,
                flush=True,
            )
            return 1

        client = ApiFootballClient(
            api_key=api_key,
            use_cache=False,
            wait_on_minute_limit=True,
            min_delay=max(0.0, float(args.delay)),
            min_remaining_day=max(0, int(args.min_remaining_day)),
        )

        try:
            harvest_stats = harvest_standings(
                client=client,
                raw_standings_dir=args.raw_standings_dir,
                competitions=competitions,
                seasons=seasons,
            )
        except CircuitBreakerOpenError as exc:
            print(
                f"Standings harvest paused by circuit breaker ({exc}). "
                f"requests={client.state.requests_made} | rem_day={client.state.remaining_day}",
                flush=True,
            )
            return 0

        print(
            f"Standings harvest summary: fetched={harvest_stats['fetched']}, "
            f"skipped={harvest_stats['skipped']}, restricted={harvest_stats['restricted']}, "
            f"total={harvest_stats['total']} | requests={harvest_stats['requests_used']} | "
            f"rem_day={client.state.remaining_day}",
            flush=True,
        )

    summary = build_standings_silver(
        raw_standings_dir=args.raw_standings_dir,
        out_file=args.out_file,
        gzip_output=args.gzip,
    )

    print("=== League Standings Silver Build Summary ===", flush=True)
    print(f"Total rows:                     {summary.total_rows}", flush=True)
    print(f"Raw Bronze files loaded:        {summary.raw_files_loaded}", flush=True)
    print(f"Unique leagues:                 {summary.unique_leagues}", flush=True)
    print(f"Unique seasons:                 {summary.unique_seasons}", flush=True)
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
