#!/usr/bin/env python3
"""Resumable /transfers Bronze harvester and offline club_transfers.csv(.gz) Silver builder.

Reads unique `team_id_identity` values from `coach_season_club.csv`, atomically
caches raw API-Football v3 `/transfers?team={team_id}` responses into Bronze
`raw_transfers/team_{team_id}.json`, and flattens/deduplicates transfers into
Silver `club_transfers.csv` (and optional `.csv.gz`).
"""

from __future__ import annotations

import argparse
import csv
import gzip
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime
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


DEFAULT_COACH_SILVER_CSV = Path("history_coach_data") / "silver" / "coach_season_club.csv"
DEFAULT_RAW_TRANSFERS_DIR = Path("raw_transfers")
DEFAULT_OUT_FILE = Path("history_coach_data") / "silver" / "club_transfers.csv"
DEFAULT_DELAY_SECONDS = 0.35
DEFAULT_MIN_REMAINING_DAY = 200

TRANSFERS_SILVER_COLUMNS: list[str] = [
    "transfer_date",
    "season_inferred",
    "player_id",
    "player_name",
    "transfer_type",
    "team_in_id",
    "team_in_name",
    "team_out_id",
    "team_out_name",
]

_ISO_DATE_PREFIX_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})(?:$|T|\s)")


@dataclass
class TransfersSilverSummary:
    """Quality report summary returned by build_transfers_silver."""

    total_rows: int
    raw_files_loaded: int
    raw_transfers_seen: int
    duplicates_removed: int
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


def infer_transfer_season(transfer_date: Any) -> int | None:
    """Infer football season start year from YYYY-MM-DD (month >= 7 -> YYYY, month <= 6 -> YYYY - 1)."""
    text = _clean_str(transfer_date)
    if not text:
        return None
    match = _ISO_DATE_PREFIX_RE.match(text)
    if not match:
        return None
    date_part = match.group(1)
    try:
        parsed = datetime.strptime(date_part, "%Y-%m-%d")
    except ValueError:
        return None
    return parsed.year if parsed.month >= 7 else parsed.year - 1


def _open_csv_text(path: Path):
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def read_unique_team_ids(coach_silver_csv: Path) -> list[int]:
    """Read sorted unique integer `team_id_identity` values from coach_season_club.csv(.gz)."""
    team_ids: set[int] = set()
    with _open_csv_text(Path(coach_silver_csv)) as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            tid = _safe_int(row.get("team_id_identity"))
            if tid is not None and tid > 0:
                team_ids.add(tid)
    return sorted(team_ids)


def harvest_transfers(
    client: ApiFootballClient,
    raw_transfers_dir: Path,
    team_ids: list[int],
) -> dict[str, int]:
    """Resumably harvest /transfers?team={team_id} into Bronze raw_transfers/team_{team_id}.json."""
    out_dir = Path(raw_transfers_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    total_teams = len(team_ids)
    fetched = 0
    skipped = 0
    restricted = 0
    errors = 0
    requests_start = client.state.requests_made

    for idx, team_id in enumerate(team_ids, start=1):
        target = out_dir / f"team_{team_id}.json"
        if read_json_dict(target) is not None:
            skipped += 1
            continue

        try:
            payload = client.get_team_transfers(team_id)
        except PlanRestrictionError as exc:
            restricted += 1
            print(
                f"[transfers {idx}/{total_teams}] team={team_id} -> plan restricted, skipped ({exc})",
                flush=True,
            )
            continue
        except CircuitBreakerOpenError:
            raise
        except ApiFootballError as exc:
            errors += 1
            print(
                f"[transfers {idx}/{total_teams}] team={team_id} -> API error, skipped ({exc})",
                file=sys.stderr,
                flush=True,
            )
            continue

        atomic_write_json(target, payload)
        fetched += 1
        response_items = payload.get("response")
        players_count = len(response_items) if isinstance(response_items, list) else 0
        print(
            f"[transfers {idx}/{total_teams}] team={team_id} -> {players_count} player records "
            f"(rem_day={client.state.remaining_day})",
            flush=True,
        )

    return {
        "total": total_teams,
        "fetched": fetched,
        "skipped": skipped,
        "restricted": restricted,
        "errors": errors,
        "requests_used": client.state.requests_made - requests_start,
    }


def flatten_transfers_payload(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten a single API-Football /transfers JSON payload into transfer rows."""
    rows: list[dict[str, Any]] = []
    response = payload.get("response")
    if not isinstance(response, list):
        return rows

    for item in response:
        if not isinstance(item, dict):
            continue
        player = item.get("player") if isinstance(item.get("player"), dict) else {}
        player_id = _safe_int(player.get("id"))
        player_name = _clean_str(player.get("name"))

        transfers = item.get("transfers")
        if not isinstance(transfers, list):
            continue

        for tr in transfers:
            if not isinstance(tr, dict):
                continue
            transfer_date = _clean_str(tr.get("date"))
            transfer_type = _clean_str(tr.get("type"))
            teams = tr.get("teams") if isinstance(tr.get("teams"), dict) else {}
            team_in = teams.get("in") if isinstance(teams.get("in"), dict) else {}
            team_out = teams.get("out") if isinstance(teams.get("out"), dict) else {}

            rows.append(
                {
                    "transfer_date": transfer_date,
                    "season_inferred": infer_transfer_season(transfer_date),
                    "player_id": player_id,
                    "player_name": player_name,
                    "transfer_type": transfer_type,
                    "team_in_id": _safe_int(team_in.get("id")),
                    "team_in_name": _clean_str(team_in.get("name")),
                    "team_out_id": _safe_int(team_out.get("id")),
                    "team_out_name": _clean_str(team_out.get("name")),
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


def build_transfers_silver(
    raw_transfers_dir: Path,
    out_file: Path,
    *,
    gzip_output: bool = False,
) -> TransfersSilverSummary:
    """Offline Bronze -> Silver consolidator for club_transfers.csv(.gz)."""
    raw_root = Path(raw_transfers_dir)
    deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
    raw_files_loaded = 0
    raw_transfers_seen = 0

    if raw_root.is_dir():
        for path in sorted(raw_root.glob("team_*.json")):
            payload = read_json_dict(path)
            if payload is None:
                continue
            raw_files_loaded += 1
            for row in flatten_transfers_payload(payload):
                raw_transfers_seen += 1
                key = (
                    row["player_id"],
                    row["transfer_date"],
                    row["team_in_id"],
                    row["team_out_id"],
                    row["transfer_type"],
                )
                existing = deduped.get(key)
                if existing is None:
                    deduped[key] = row
                else:
                    if not existing["player_name"] and row["player_name"]:
                        existing["player_name"] = row["player_name"]
                    if not existing["team_in_name"] and row["team_in_name"]:
                        existing["team_in_name"] = row["team_in_name"]
                    if not existing["team_out_name"] and row["team_out_name"]:
                        existing["team_out_name"] = row["team_out_name"]

    sorted_rows = sorted(
        deduped.values(),
        key=lambda r: (
            r["transfer_date"],
            r["player_id"] if r["player_id"] is not None else -1,
            r["team_in_id"] if r["team_in_id"] is not None else -1,
            r["team_out_id"] if r["team_out_id"] is not None else -1,
            r["transfer_type"],
        ),
    )

    serialized_rows: list[dict[str, str]] = [
        {
            "transfer_date": r["transfer_date"],
            "season_inferred": _fmt_int(r["season_inferred"]),
            "player_id": _fmt_int(r["player_id"]),
            "player_name": r["player_name"],
            "transfer_type": r["transfer_type"],
            "team_in_id": _fmt_int(r["team_in_id"]),
            "team_in_name": r["team_in_name"],
            "team_out_id": _fmt_int(r["team_out_id"]),
            "team_out_name": r["team_out_name"],
        }
        for r in sorted_rows
    ]

    out_path = Path(out_file)
    out_bytes = _write_csv_atomic(out_path, TRANSFERS_SILVER_COLUMNS, serialized_rows)

    gz_path: Path | None = None
    gz_bytes = 0
    if gzip_output:
        gz_path = Path(f"{out_path}.gz")
        gz_bytes = _gzip_file_atomic(out_path, gz_path)

    return TransfersSilverSummary(
        total_rows=len(serialized_rows),
        raw_files_loaded=raw_files_loaded,
        raw_transfers_seen=raw_transfers_seen,
        duplicates_removed=raw_transfers_seen - len(serialized_rows),
        out_file=out_path,
        out_file_bytes=out_bytes,
        gz_file=gz_path,
        gz_file_bytes=gz_bytes,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Resumable /transfers?team={team_id} Bronze harvester and offline "
            "Silver club_transfers.csv(.gz) builder."
        ),
    )
    parser.add_argument(
        "--coach-silver-csv",
        type=Path,
        default=DEFAULT_COACH_SILVER_CSV,
        help=f"Input Silver coach_season_club.csv path (default: {DEFAULT_COACH_SILVER_CSV}).",
    )
    parser.add_argument(
        "--raw-transfers-dir",
        type=Path,
        default=DEFAULT_RAW_TRANSFERS_DIR,
        help=f"Bronze raw transfers directory (default: {DEFAULT_RAW_TRANSFERS_DIR}).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help=f"Output Silver club_transfers.csv path (default: {DEFAULT_OUT_FILE}).",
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
        help="Skip API harvesting and build club_transfers.csv purely from local Bronze files.",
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
        silver_path = Path(args.coach_silver_csv)
        if not silver_path.is_file():
            print(
                f"Error: --coach-silver-csv not found: {silver_path}",
                file=sys.stderr,
                flush=True,
            )
            return 1

        team_ids = read_unique_team_ids(silver_path)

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
            harvest_stats = harvest_transfers(
                client=client,
                raw_transfers_dir=args.raw_transfers_dir,
                team_ids=team_ids,
            )
        except CircuitBreakerOpenError as exc:
            print(
                f"Transfers harvest paused by circuit breaker ({exc}). "
                f"requests={client.state.requests_made} | rem_day={client.state.remaining_day}",
                flush=True,
            )
            return 0

        print(
            f"Transfers harvest summary: fetched={harvest_stats['fetched']}, "
            f"skipped={harvest_stats['skipped']}, restricted={harvest_stats['restricted']}, "
            f"total={harvest_stats['total']} | requests={harvest_stats['requests_used']} | "
            f"rem_day={client.state.remaining_day}",
            flush=True,
        )

    summary = build_transfers_silver(
        raw_transfers_dir=args.raw_transfers_dir,
        out_file=args.out_file,
        gzip_output=args.gzip,
    )

    print("=== Club Transfers Silver Build Summary ===", flush=True)
    print(f"Total unique transfers:         {summary.total_rows}", flush=True)
    print(f"Raw transfers seen:             {summary.raw_transfers_seen}", flush=True)
    print(f"Duplicates removed:             {summary.duplicates_removed}", flush=True)
    print(f"Raw Bronze files loaded:        {summary.raw_files_loaded}", flush=True)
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
