#!/usr/bin/env python3
"""Atomic, resumable bulk /fixtures?ids=... batch harvester for API-Football v3."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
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
    atomic_write_json,
    load_competitions_config,
    read_json_dict,
    resolve_seasons,
)
from scripts.raw_store import slugify


DEFAULT_RAW_FIXTURES_DIR = Path("data_lake") / "raw_fixtures"
DEFAULT_SEASONS = "2023,2024,2025,2026"
DEFAULT_BATCH_SIZE = 20
MAX_BATCH_SIZE = 20
DEFAULT_DELAY_SECONDS = 0.35
DEFAULT_MIN_REMAINING_DAY = 200
FINISHED_STATUSES: frozenset[str] = frozenset({"FT", "AET", "PEN"})
FIXTURE_IDS_FILENAME = "fixture_ids.json"
COMPLETE_MARKER_NAME = "_complete.json"


class RequestCapReachedError(Exception):
    """Raised when the optional --max-requests safety cap is reached."""


def parse_league_ids(league_ids_arg: str | None) -> set[int] | None:
    """Parse an optional comma-separated list of integer league IDs."""
    if not league_ids_arg:
        return None
    parsed: set[int] = set()
    for part in league_ids_arg.split(","):
        cleaned = part.strip()
        if not cleaned:
            continue
        if not cleaned.isdigit():
            raise ValueError(
                f"Invalid league ID value: {cleaned!r}. Expected comma-separated integers like 39,140."
            )
        parsed.add(int(cleaned))
    if not parsed:
        raise ValueError("No valid league IDs provided in --league-ids.")
    return parsed


def filter_competitions_by_ids(
    competitions: list[dict[str, Any]],
    league_ids: set[int] | None,
) -> list[dict[str, Any]]:
    """Filter competition entries to the requested league IDs (preserving config order)."""
    if league_ids is None:
        return list(competitions)
    return [comp for comp in competitions if int(comp["id"]) in league_ids]


def extract_finished_fixture_ids(payload: dict[str, Any]) -> tuple[list[int], int]:
    """Return sorted unique finished fixture IDs (FT/AET/PEN) and total fixture count."""
    response = payload.get("response") or []
    if not isinstance(response, list):
        return [], 0

    finished: set[int] = set()
    total_count = 0
    for item in response:
        if not isinstance(item, dict):
            continue
        total_count += 1
        fixture = item.get("fixture") or {}
        if not isinstance(fixture, dict):
            continue
        status = fixture.get("status") or {}
        short_status = str(status.get("short") or "").strip().upper() if isinstance(status, dict) else ""
        if short_status not in FINISHED_STATUSES:
            continue
        raw_id = fixture.get("id")
        if raw_id is None or isinstance(raw_id, bool):
            continue
        try:
            finished.add(int(raw_id))
        except (TypeError, ValueError):
            continue

    return sorted(finished), total_count


def chunk_ids(fixture_ids: list[int], batch_size: int) -> list[list[int]]:
    """Split fixture IDs into deterministic slices of size `batch_size`."""
    if batch_size < 1 or batch_size > MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {MAX_BATCH_SIZE}, got {batch_size}.")
    return [fixture_ids[i : i + batch_size] for i in range(0, len(fixture_ids), batch_size)]


def _check_request_cap(
    client: ApiFootballClient,
    requests_start: int,
    max_requests: int | None,
) -> None:
    if max_requests is None:
        return
    used = client.state.requests_made - requests_start
    if used >= max_requests:
        raise RequestCapReachedError(
            f"Safety cap reached ({used}/{max_requests} requests used in this run)."
        )


def harvest_league_fixtures(
    client: ApiFootballClient,
    raw_fixtures_dir: Path,
    competition: dict[str, Any],
    season: int,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    max_requests: int | None = None,
    requests_start: int = 0,
) -> dict[str, Any]:
    """Harvest finished fixtures for a single (season, league) in 20-ID batches.

    Raises CircuitBreakerOpenError, RequestCapReachedError, or PlanRestrictionError
    to the caller without writing _complete.json.
    """
    if batch_size < 1 or batch_size > MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {MAX_BATCH_SIZE}, got {batch_size}.")

    league_id = int(competition["id"])
    league_name = str(competition.get("name") or f"league-{league_id}")
    league_slug = slugify(league_name, fallback="league")

    league_dir = Path(raw_fixtures_dir) / f"season={season}" / f"league={league_id}_{league_slug}"
    marker_path = league_dir / COMPLETE_MARKER_NAME

    if read_json_dict(marker_path) is not None:
        return {
            "status": "skipped",
            "league_id": league_id,
            "league_slug": league_slug,
            "season": season,
            "finished_fixtures": 0,
            "batches_total": 0,
            "batches_fetched": 0,
        }

    # 1. Fetch or reuse fixture_ids.json
    ids_path = league_dir / FIXTURE_IDS_FILENAME
    ids_payload = read_json_dict(ids_path)
    if ids_payload is None or not isinstance(ids_payload.get("fixture_ids"), list):
        _check_request_cap(client, requests_start, max_requests)
        league_fixtures_payload = client.get_league_fixtures(league_id=league_id, season=season)
        fixture_ids, total_fixtures = extract_finished_fixture_ids(league_fixtures_payload)
        ids_payload = {
            "league_id": league_id,
            "league_name": league_name,
            "league_slug": league_slug,
            "season": season,
            "total_fixtures": total_fixtures,
            "finished_count": len(fixture_ids),
            "finished_statuses": sorted(FINISHED_STATUSES),
            "fixture_ids": fixture_ids,
            "fetched_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        atomic_write_json(ids_path, ids_payload)
    else:
        fixture_ids = [int(fid) for fid in ids_payload["fixture_ids"]]

    # 2. Fetch or resume each batch_NNN.json
    batches = chunk_ids(fixture_ids, batch_size=batch_size)
    batches_fetched = 0
    for batch_idx, chunk in enumerate(batches, start=1):
        batch_path = league_dir / f"batch_{batch_idx:03d}.json"
        if read_json_dict(batch_path) is not None:
            continue
        _check_request_cap(client, requests_start, max_requests)
        batch_payload = client.get_fixtures_by_ids(chunk)
        atomic_write_json(batch_path, batch_payload)
        batches_fetched += 1

    # 3. All batches completed cleanly — atomically write _complete.json
    marker_payload: dict[str, Any] = {
        "league_id": league_id,
        "league_name": league_name,
        "league_slug": league_slug,
        "country": competition.get("country", ""),
        "type": competition.get("type", ""),
        "tier": competition.get("tier", ""),
        "season": season,
        "finished_fixtures": len(fixture_ids),
        "batch_size": batch_size,
        "batches_total": len(batches),
        "completed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    atomic_write_json(marker_path, marker_payload)

    return {
        "status": "completed",
        "league_id": league_id,
        "league_slug": league_slug,
        "season": season,
        "finished_fixtures": len(fixture_ids),
        "batches_total": len(batches),
        "batches_fetched": batches_fetched,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Atomic, resumable bulk /fixtures?ids=... batch harvester for API-Football v3.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to competitions JSON config (default: config/competitions.json).",
    )
    parser.add_argument(
        "--raw-fixtures-dir",
        type=Path,
        default=DEFAULT_RAW_FIXTURES_DIR,
        help="Bronze raw fixtures root directory (default: data_lake/raw_fixtures).",
    )
    parser.add_argument(
        "--seasons",
        type=str,
        default=DEFAULT_SEASONS,
        help=f"Comma-separated season start years (default: {DEFAULT_SEASONS}).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Fixtures per /fixtures?ids=... request (default: {DEFAULT_BATCH_SIZE}, max: {MAX_BATCH_SIZE}).",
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
        "--max-requests",
        type=int,
        default=None,
        help="Optional maximum API requests to perform in this run before pausing cleanly.",
    )
    parser.add_argument(
        "--league-ids",
        type=str,
        default=None,
        help="Optional comma-separated league ID filter (e.g. 39,140,135).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    try:
        if args.batch_size < 1 or args.batch_size > MAX_BATCH_SIZE:
            raise ValueError(
                f"--batch-size must be between 1 and {MAX_BATCH_SIZE}, got {args.batch_size}."
            )
        if args.max_requests is not None and args.max_requests < 1:
            raise ValueError(f"--max-requests must be >= 1, got {args.max_requests}.")
        default_last_n, all_competitions = load_competitions_config(args.config)
        league_ids_filter = parse_league_ids(args.league_ids)
        competitions = filter_competitions_by_ids(all_competitions, league_ids_filter)
        seasons = resolve_seasons(args.seasons, default_last_n=default_last_n)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"Error loading configuration/arguments: {exc}", file=sys.stderr, flush=True)
        return 1

    if not competitions:
        print("No competitions matched the selected configuration/league IDs.", file=sys.stderr, flush=True)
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

    work_items: list[tuple[dict[str, Any], int]] = [
        (comp, season)
        for comp in competitions
        for season in seasons
    ]
    total_items = len(work_items)
    completed_count = 0
    skipped_count = 0
    requests_start = client.state.requests_made

    for idx, (comp, season) in enumerate(work_items, start=1):
        league_id = int(comp["id"])
        league_slug = slugify(str(comp.get("name") or f"league-{league_id}"), fallback="league")

        try:
            result = harvest_league_fixtures(
                client=client,
                raw_fixtures_dir=args.raw_fixtures_dir,
                competition=comp,
                season=season,
                batch_size=args.batch_size,
                max_requests=args.max_requests,
                requests_start=requests_start,
            )
        except CircuitBreakerOpenError as exc:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"paused by circuit breaker ({exc})",
                flush=True,
            )
            print(
                f"Fixtures harvest summary: completed={completed_count}, skipped={skipped_count}, "
                f"total={total_items} | requests={client.state.requests_made - requests_start} | "
                f"rem_day={client.state.remaining_day}",
                flush=True,
            )
            return 0
        except RequestCapReachedError as exc:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"paused by --max-requests ({exc})",
                flush=True,
            )
            print(
                f"Fixtures harvest summary: completed={completed_count}, skipped={skipped_count}, "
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
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"already complete, skipped (0 API calls)",
                flush=True,
            )
        else:
            completed_count += 1
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"{result['finished_fixtures']} fixtures, {result['batches_total']} batches "
                f"(fetched={result['batches_fetched']}, rem_day={client.state.remaining_day})",
                flush=True,
            )

    print(
        f"Fixtures harvest summary: completed={completed_count}, skipped={skipped_count}, "
        f"total={total_items} | requests={client.state.requests_made - requests_start} | "
        f"rem_day={client.state.remaining_day}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
