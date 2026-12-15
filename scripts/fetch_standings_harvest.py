#!/usr/bin/env python3
"""Atomic, resumable bulk /standings harvester for API-Football v3."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.client import (
    ApiFootballClient,
    ApiFootballError,
    CircuitBreakerOpenError,
    PlanRestrictionError,
    load_api_key,
)
from scripts.fetch_league_harvest import (
    DEFAULT_CONFIG_PATH,
    DEFAULT_DAILY_RESERVE,
    atomic_write_json,
    read_json_dict,
    resolve_seasons,
)
from scripts.raw_store import DEFAULT_RAW_DIR, slugify


DEFAULT_DELAY_SECONDS = 0.35
STANDINGS_FILENAME = "standings.json"


def load_standings_config(config_path: Path) -> tuple[int, int | None, list[dict[str, Any]]]:
    """Load default_last_n_seasons, optional active_season, and competition entries."""
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid competitions config at {config_path}: expected JSON object.")
    default_last_n = int(raw.get("default_last_n_seasons", 6))
    if default_last_n < 1:
        raise ValueError(f"default_last_n_seasons must be >= 1, got {default_last_n}.")
    raw_active = raw.get("active_season")
    active_season = int(raw_active) if raw_active is not None else None
    competitions = raw.get("competitions")
    if not isinstance(competitions, list):
        raise ValueError(f"Invalid competitions config at {config_path}: 'competitions' must be a list.")
    return default_last_n, active_season, competitions


def _existing_standings_path(raw_dir: Path, season: int, league_id: int, preferred_path: Path) -> Path | None:
    """Return an existing valid standings.json path for (season, league_id) if present."""
    if read_json_dict(preferred_path) is not None:
        return preferred_path
    season_dir = Path(raw_dir) / f"season={season}"
    if not season_dir.is_dir():
        return None
    for candidate in sorted(season_dir.glob(f"league={league_id}_*/{STANDINGS_FILENAME}")):
        if read_json_dict(candidate) is not None:
            return candidate
    return None


def harvest_competition_standings(
    client: ApiFootballClient,
    raw_dir: Path,
    competition: dict[str, Any],
    season: int,
    *,
    refresh: bool = False,
) -> dict[str, Any]:
    """Fetch and atomically store /standings for a single (competition, season)."""
    league_id = int(competition["id"])
    league_name = str(competition.get("name") or f"league-{league_id}")
    league_slug = slugify(league_name, fallback="league")

    league_dir = Path(raw_dir) / f"season={season}" / f"league={league_id}_{league_slug}"
    target_path = league_dir / STANDINGS_FILENAME

    if not refresh and _existing_standings_path(Path(raw_dir), season, league_id, target_path) is not None:
        return {
            "status": "skipped",
            "league_id": league_id,
            "league_slug": league_slug,
            "season": season,
            "results": 0,
            "path": target_path,
        }

    payload = client.get_standings(league_id=league_id, season=season)
    atomic_write_json(target_path, payload)

    return {
        "status": "fetched",
        "league_id": league_id,
        "league_slug": league_slug,
        "season": season,
        "results": int(payload.get("results") or 0),
        "path": target_path,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Atomic, resumable bulk /standings harvester for API-Football v3.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to competitions JSON config (default: config/competitions.json).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help="Bronze raw data lake root directory (default: data_lake/raw).",
    )
    parser.add_argument(
        "--seasons",
        type=str,
        default=None,
        help="Optional comma-separated season start years (e.g. 2021,2022,2023,2024,2025,2026).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_DELAY_SECONDS,
        help=f"Minimum delay in seconds between API requests (default: {DEFAULT_DELAY_SECONDS}).",
    )
    parser.add_argument(
        "--daily-reserve",
        type=int,
        default=DEFAULT_DAILY_RESERVE,
        help=f"Stop cleanly when remaining daily quota <= this value (default: {DEFAULT_DAILY_RESERVE}).",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Re-fetch standings even if standings.json already exists.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    try:
        default_last_n, active_season, competitions = load_standings_config(args.config)
        seasons = resolve_seasons(
            args.seasons,
            default_last_n=default_last_n,
            current_season=active_season,
        )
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
        min_remaining_day=max(0, int(args.daily_reserve)),
    )

    work_items: list[tuple[dict[str, Any], int]] = [
        (comp, season)
        for comp in competitions
        for season in seasons
    ]
    total_items = len(work_items)
    fetched_count = 0
    skipped_count = 0
    requests_start = client.state.requests_made

    for idx, (comp, season) in enumerate(work_items, start=1):
        league_id = int(comp["id"])
        league_slug = slugify(str(comp.get("name") or f"league-{league_id}"), fallback="league")

        try:
            result = harvest_competition_standings(
                client=client,
                raw_dir=args.raw_dir,
                competition=comp,
                season=season,
                refresh=args.refresh,
            )
        except CircuitBreakerOpenError as exc:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"paused by circuit breaker ({exc})",
                flush=True,
            )
            print(
                f"Standings summary: fetched={fetched_count}, skipped={skipped_count}, "
                f"total={total_items} | requests={client.state.requests_made - requests_start} | "
                f"rem_day={client.state.remaining_day}",
                flush=True,
            )
            return 0
        except PlanRestrictionError as exc:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"plan restricted, skipped ({exc})",
                flush=True,
            )
            continue
        except ApiFootballError as exc:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"API error, skipped ({exc})",
                file=sys.stderr,
                flush=True,
            )
            continue

        if result["status"] == "skipped":
            skipped_count += 1
        else:
            fetched_count += 1
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"standings saved (results={result['results']}, rem_day={client.state.remaining_day})",
                flush=True,
            )

    print(
        f"Standings summary: fetched={fetched_count}, skipped={skipped_count}, "
        f"total={total_items} | requests={client.state.requests_made - requests_start} | "
        f"rem_day={client.state.remaining_day}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
