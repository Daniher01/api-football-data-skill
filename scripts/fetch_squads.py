#!/usr/bin/env python3
"""Resumable /players/squads Bronze harvester and offline club_squads_current.csv(.gz) Silver builder.

Note: API-Football v3 `/players/squads?team={team_id}` returns the current squad
snapshot for a club (it does not accept a `season` parameter).

Reads unique `team_id` values from one or more Silver CSV sources (e.g.
`clubs_master.csv`, `club_season_style.csv`, `coach_season_club.csv`), atomically
caches raw responses into `raw_squads/team_{team_id}.json`, and flattens them
into `club_squads_current.csv(.gz)`.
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


DEFAULT_RAW_SQUADS_DIR = Path("raw_squads")
DEFAULT_OUT_FILE = Path("history_coach_data") / "silver" / "club_squads_current.csv"
DEFAULT_DELAY_SECONDS = 0.22
DEFAULT_MIN_REMAINING_DAY = 200

SQUADS_SILVER_COLUMNS: list[str] = [
    "team_id",
    "team_name",
    "player_id",
    "player_name",
    "age",
    "jersey_number",
    "position",
    "photo_url",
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


def _fmt_int(value: int | None) -> str:
    return "" if value is None else str(value)


def _open_csv_text(path: Path):
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def collect_team_ids(csv_paths: list[Path]) -> list[int]:
    team_ids: set[int] = set()
    candidate_cols = ("team_id", "team_id_identity")
    for path in csv_paths:
        if not path.is_file():
            continue
        with _open_csv_text(path) as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                for col in candidate_cols:
                    tid = _safe_int(row.get(col))
                    if tid is not None:
                        team_ids.add(tid)
                        break
    return sorted(team_ids)


def harvest_squads(
    *,
    team_ids: list[int],
    raw_dir: Path,
    client: ApiFootballClient,
    force: bool = False,
) -> dict[str, int]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    stats = {"total_teams": len(team_ids), "cached": 0, "fetched": 0, "errors": 0, "stopped_quota": 0}

    for idx, team_id in enumerate(team_ids, start=1):
        out_path = raw_dir / f"team_{team_id}.json"
        if not force and out_path.is_file():
            existing = read_json_dict(out_path)
            if existing is not None and isinstance(existing.get("response"), list):
                stats["cached"] += 1
                continue

        try:
            payload = client.get_team_squad(team_id)
            atomic_write_json(
                out_path,
                {
                    "team_id": team_id,
                    "results": payload.get("results"),
                    "errors": payload.get("errors"),
                    "response": payload.get("response") or [],
                },
            )
            stats["fetched"] += 1
            if stats["fetched"] % 100 == 0 or idx == len(team_ids):
                print(
                    f"  [squads] {idx}/{len(team_ids)} | fetched={stats['fetched']} "
                    f"cached={stats['cached']} errors={stats['errors']} "
                    f"rem_day={client.state.remaining_day}",
                    flush=True,
                )
        except CircuitBreakerOpenError as exc:
            print(f"  [squads] Stopped by circuit breaker/quota: {exc}", flush=True)
            stats["stopped_quota"] = 1
            return stats
        except (PlanRestrictionError, ApiFootballError) as exc:
            stats["errors"] += 1
            print(f"  [squads] WARN team={team_id}: {exc}", flush=True)

    return stats


def build_squads_silver(*, raw_dir: Path, out_file: Path, write_gzip: bool = True) -> dict[str, Any]:
    raw_files = sorted(raw_dir.glob("team_*.json"))
    rows: list[dict[str, str]] = []
    seen_keys: set[tuple[int, int]] = set()
    teams_with_players = 0

    for path in raw_files:
        doc = read_json_dict(path)
        if not doc:
            continue
        resp = doc.get("response") or []
        if not resp:
            continue
        team_block = resp[0] if isinstance(resp[0], dict) else {}
        team_info = team_block.get("team") or {}
        team_id = _safe_int(team_info.get("id")) or _safe_int(doc.get("team_id"))
        team_name = _clean_str(team_info.get("name"))
        players = team_block.get("players") or []
        if team_id is None or not players:
            continue
        teams_with_players += 1
        for player in players:
            if not isinstance(player, dict):
                continue
            player_id = _safe_int(player.get("id"))
            if player_id is None:
                continue
            key = (team_id, player_id)
            if key in seen_keys:
                continue
            seen_keys.add(key)
            rows.append(
                {
                    "team_id": str(team_id),
                    "team_name": team_name,
                    "player_id": str(player_id),
                    "player_name": _clean_str(player.get("name")),
                    "age": _fmt_int(_safe_int(player.get("age"))),
                    "jersey_number": _fmt_int(_safe_int(player.get("number"))),
                    "position": _clean_str(player.get("position")),
                    "photo_url": _clean_str(player.get("photo")),
                }
            )

    rows.sort(key=lambda r: (int(r["team_id"]), int(r["player_id"])))
    out_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_file.parent / f".{out_file.name}.tmp.{os.getpid()}"
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=SQUADS_SILVER_COLUMNS, extrasaction="ignore")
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
        "teams_with_players": teams_with_players,
        "rows": len(rows),
        "csv_bytes": csv_bytes,
        "gz_bytes": gz_bytes,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Harvest /players/squads and build club_squads_current Silver.")
    parser.add_argument("--team-sources", type=Path, nargs="+", required=True)
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_SQUADS_DIR)
    parser.add_argument("--out-file", type=Path, default=DEFAULT_OUT_FILE)
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECONDS)
    parser.add_argument("--min-remaining-day", type=int, default=DEFAULT_MIN_REMAINING_DAY)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--gzip", action="store_true")
    args = parser.parse_args(argv)

    if not args.build_only:
        team_ids = collect_team_ids(args.team_sources)
        print(f"[squads] Collected {len(team_ids):,} unique team_ids from {len(args.team_sources)} sources", flush=True)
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
        h_stats = harvest_squads(team_ids=team_ids, raw_dir=args.raw_dir, client=client, force=args.force)
        print(f"[squads] Harvest complete: {h_stats}", flush=True)

    summary = build_squads_silver(raw_dir=args.raw_dir, out_file=args.out_file, write_gzip=args.gzip)
    print(
        f"[squads] Silver built: {summary['rows']:,} player-club rows across {summary['teams_with_players']:,} clubs "
        f"({_format_bytes(summary['csv_bytes'])})",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
