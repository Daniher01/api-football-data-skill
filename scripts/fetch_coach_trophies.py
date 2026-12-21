#!/usr/bin/env python3
"""Resumable /trophies Bronze harvester and offline coach_trophies.csv(.gz) Silver builder.

Note: API-Football v3 `/trophies?coach={coach_id}` returns the complete career
trophy history across all seasons in a single request.

Reads unique `coach_id` values in priority order (first from `coach_season_club.csv`,
then optionally remaining coaches from `coaches_master.csv`), atomically caches
raw responses into `raw_coach_trophies/coach_{coach_id}.json`, and flattens them
into `coach_trophies.csv(.gz)`.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import os
import sys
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
from scripts.fetch_league_harvest import atomic_write_json, read_json_dict


DEFAULT_RAW_TROPHIES_DIR = Path("raw_coach_trophies")
DEFAULT_OUT_FILE = Path("history_coach_data") / "silver" / "coach_trophies.csv"
DEFAULT_DELAY_SECONDS = 0.22
DEFAULT_MIN_REMAINING_DAY = 200

TROPHIES_SILVER_COLUMNS: list[str] = [
    "coach_id",
    "league",
    "country",
    "season",
    "place",
    "is_winner",
]


def _clean_str(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return ""
    return str(value).strip()


def _safe_int(value: Any) -> int | None:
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


def _open_csv_text(path: Path):
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def collect_ordered_coach_ids(csv_paths: list[Path]) -> list[int]:
    """Collect unique coach_ids preserving source priority order (sorted within each source)."""
    seen: set[int] = set()
    ordered: list[int] = []
    candidate_cols = ("coach_id_identity", "coach_id")

    for path in csv_paths:
        if not path.is_file():
            continue
        batch: set[int] = set()
        with _open_csv_text(path) as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                for col in candidate_cols:
                    cid = _safe_int(row.get(col))
                    if cid is not None:
                        if cid not in seen:
                            batch.add(cid)
                        break
        for cid in sorted(batch):
            seen.add(cid)
            ordered.append(cid)
    return ordered


def harvest_coach_trophies(
    *,
    coach_ids: list[int],
    raw_dir: Path,
    client: ApiFootballClient,
    force: bool = False,
) -> dict[str, int]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    stats = {"total_coaches": len(coach_ids), "cached": 0, "fetched": 0, "errors": 0, "stopped_quota": 0}

    for idx, coach_id in enumerate(coach_ids, start=1):
        out_path = raw_dir / f"coach_{coach_id}.json"
        if not force and out_path.is_file():
            existing = read_json_dict(out_path)
            if existing is not None and isinstance(existing.get("response"), list):
                stats["cached"] += 1
                continue

        try:
            payload = client.get_coach_trophies(coach_id)
            atomic_write_json(
                out_path,
                {
                    "coach_id": coach_id,
                    "results": payload.get("results"),
                    "errors": payload.get("errors"),
                    "response": payload.get("response") or [],
                },
            )
            stats["fetched"] += 1
            if stats["fetched"] % 150 == 0 or idx == len(coach_ids):
                print(
                    f"  [trophies] {idx}/{len(coach_ids)} | fetched={stats['fetched']} "
                    f"cached={stats['cached']} errors={stats['errors']} "
                    f"rem_day={client.state.remaining_day}",
                    flush=True,
                )
        except CircuitBreakerOpenError as exc:
            print(f"  [trophies] Stopped by circuit breaker/quota: {exc}", flush=True)
            stats["stopped_quota"] = 1
            return stats
        except (PlanRestrictionError, ApiFootballError) as exc:
            stats["errors"] += 1
            print(f"  [trophies] WARN coach={coach_id}: {exc}", flush=True)

    return stats


def build_trophies_silver(*, raw_dir: Path, out_file: Path, write_gzip: bool = True) -> dict[str, Any]:
    raw_files = sorted(raw_dir.glob("coach_*.json"))
    rows: list[dict[str, str]] = []
    seen_keys: set[tuple[int, str, str, str, str]] = set()
    coaches_with_trophies = 0

    for path in raw_files:
        doc = read_json_dict(path)
        if not doc:
            continue
        coach_id = _safe_int(doc.get("coach_id"))
        if coach_id is None:
            continue
        resp = doc.get("response") or []
        if resp:
            coaches_with_trophies += 1
        for item in resp:
            if not isinstance(item, dict):
                continue
            league = _clean_str(item.get("league"))
            country = _clean_str(item.get("country"))
            season = _clean_str(item.get("season"))
            place = _clean_str(item.get("place"))
            key = (coach_id, league, country, season, place)
            if key in seen_keys:
                continue
            seen_keys.add(key)
            rows.append(
                {
                    "coach_id": str(coach_id),
                    "league": league,
                    "country": country,
                    "season": season,
                    "place": place,
                    "is_winner": "true" if place.lower() == "winner" else "false",
                }
            )

    rows.sort(key=lambda r: (int(r["coach_id"]), r["season"], r["league"], r["place"]))
    out_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_file.parent / f".{out_file.name}.tmp.{os.getpid()}"
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=TROPHIES_SILVER_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp_path, out_file)

    csv_bytes = out_file.stat().st_size
    gz_bytes = 0
    if write_gzip:
        gz_path = out_file.with_name(f"{out_file.name}.gz")
        _gzip_file_atomic(out_file, gz_path)
        gz_bytes = gz_path.stat().st_size

    return {
        "raw_files": len(raw_files),
        "coaches_with_trophies": coaches_with_trophies,
        "rows": len(rows),
        "csv_bytes": csv_bytes,
        "gz_bytes": gz_bytes,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Harvest /trophies?coach= and build coach_trophies Silver.")
    parser.add_argument("--coach-sources", type=Path, nargs="+", required=True)
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_TROPHIES_DIR)
    parser.add_argument("--out-file", type=Path, default=DEFAULT_OUT_FILE)
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECONDS)
    parser.add_argument("--min-remaining-day", type=int, default=DEFAULT_MIN_REMAINING_DAY)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--gzip", action="store_true")
    args = parser.parse_args(argv)

    if not args.build_only:
        coach_ids = collect_ordered_coach_ids(args.coach_sources)
        print(f"[trophies] Collected {len(coach_ids):,} unique coach_ids from {len(args.coach_sources)} sources", flush=True)
        api_key = load_api_key()
        if not api_key:
            print("ERROR: API_FOOTBALL_API_KEY not found in environment or .env", file=sys.stderr)
            return 1
        client = ApiFootballClient(
            api_key=api_key,
            use_cache=False,
            min_delay=args.delay,
            min_remaining_day=args.min_remaining_day,
        )
        h_stats = harvest_coach_trophies(coach_ids=coach_ids, raw_dir=args.raw_dir, client=client, force=args.force)
        print(f"[trophies] Harvest complete: {h_stats}", flush=True)

    summary = build_trophies_silver(raw_dir=args.raw_dir, out_file=args.out_file, write_gzip=args.gzip)
    print(
        f"[trophies] Silver built: {summary['rows']:,} trophy rows across {summary['coaches_with_trophies']:,}/{summary['raw_files']:,} coaches "
        f"({_format_bytes(summary['csv_bytes'])})",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
