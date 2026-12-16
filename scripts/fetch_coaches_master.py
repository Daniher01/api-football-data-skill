#!/usr/bin/env python3
"""Resumable /coachs harvester and offline coaches_master.csv(.gz) Silver builder.

Reads unique `team_id_identity` (and `coach_id_identity`) values from
`coach_season_club.csv`, atomically caches raw API-Football v3 `/coachs`
responses into Bronze `raw_coaches/team_{team_id}.json` (and optional
`raw_coaches/coach_{coach_id}.json`), and builds the deduplicated Silver
`coaches_master.csv` (with optional `.gz`) ensuring 100% coverage of all
coaches present in `coach_season_club.csv`.
"""

from __future__ import annotations

import argparse
import csv
import gzip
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
from scripts.fetch_league_harvest import atomic_write_json, read_json_dict


DEFAULT_COACH_SILVER_CSV = Path("data_lake") / "history_coach_data" / "silver" / "coach_season_club.csv"
DEFAULT_RAW_COACHES_DIR = Path("data_lake") / "raw_coaches"
DEFAULT_OUT_FILE = Path("data_lake") / "history_coach_data" / "silver" / "coaches_master.csv"
DEFAULT_DELAY_SECONDS = 0.35
DEFAULT_MIN_REMAINING_DAY = 200

COACHES_MASTER_COLUMNS: list[str] = [
    "coach_id",
    "coach_name",
    "firstname",
    "lastname",
    "age",
    "birth_date",
    "birth_place",
    "birth_country",
    "nationality",
    "height_cm",
    "weight_kg",
    "photo_url",
    "current_team_id",
    "current_team_name",
    "career_clubs_count",
    "career_first_start",
    "career_json",
]

_NUMBER_RE = re.compile(r"\d+(?:[.,]\d+)?")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")


class RequestCapReachedError(Exception):
    """Raised when the optional --max-requests safety cap is reached."""


@dataclass
class SilverCoachFallback:
    """Minimal coach metadata extracted from coach_season_club.csv for fallback coverage."""

    coach_id: int
    coach_name: str | None = None
    photo_url: str | None = None
    last_season: int = -1


@dataclass
class CoachesMasterSummary:
    """Quality report summary returned by build_coaches_master."""

    total_coaches: int
    api_enriched_coaches: int
    fallback_only_coaches: int
    raw_files_loaded: int
    out_file: Path
    out_file_bytes: int
    gz_file: Path | None = None
    gz_file_bytes: int = 0


def _clean_str(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text if text else None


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


def parse_height_cm(raw: Any) -> int | None:
    """Parse an API-Football height value (e.g. '180 cm', '1.82 m', 180) to integer cm."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        if val <= 0:
            return None
        if val < 3.0:
            return int(round(val * 100.0))
        return int(round(val))

    text = str(raw).strip()
    if not text:
        return None
    match = _NUMBER_RE.search(text)
    if not match:
        return None
    try:
        val = float(match.group(0).replace(",", "."))
    except ValueError:
        return None
    if val <= 0:
        return None

    lower = text.lower()
    if "cm" not in lower and "m" in lower and val < 3.0:
        return int(round(val * 100.0))
    return int(round(val))


def parse_weight_kg(raw: Any) -> int | None:
    """Parse an API-Football weight value (e.g. '75 kg', '75.4 kg', 75) to integer kg."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = int(round(float(raw)))
        return val if val > 0 else None

    text = str(raw).strip()
    if not text:
        return None
    match = _NUMBER_RE.search(text)
    if not match:
        return None
    try:
        val = int(round(float(match.group(0).replace(",", "."))))
    except ValueError:
        return None
    return val if val > 0 else None


def _normalize_iso_date(raw: Any) -> str | None:
    text = _clean_str(raw)
    if not text:
        return None
    if _ISO_DATE_RE.match(text):
        return text[:10]
    return None


def _open_csv_text(path: Path):
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def read_coach_silver_identities(
    coach_silver_csv: Path,
) -> tuple[list[int], dict[int, SilverCoachFallback]]:
    """Extract sorted unique team IDs and coach fallback metadata from coach_season_club.csv."""
    team_ids: set[int] = set()
    coaches: dict[int, SilverCoachFallback] = {}

    with _open_csv_text(Path(coach_silver_csv)) as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            tid = _safe_int(row.get("team_id_identity"))
            if tid is not None and tid > 0:
                team_ids.add(tid)

            cid = _safe_int(row.get("coach_id_identity"))
            if cid is None or cid <= 0:
                continue

            season = _safe_int(row.get("season_identity"))
            season_val = season if season is not None else -1
            name = _clean_str(row.get("coach_name_identity"))
            photo = _clean_str(row.get("coach_photo_identity"))

            existing = coaches.get(cid)
            if existing is None:
                coaches[cid] = SilverCoachFallback(
                    coach_id=cid,
                    coach_name=name,
                    photo_url=photo,
                    last_season=season_val,
                )
            else:
                if season_val >= existing.last_season:
                    existing.last_season = season_val
                    if name:
                        existing.coach_name = name
                    if photo:
                        existing.photo_url = photo
                else:
                    if not existing.coach_name and name:
                        existing.coach_name = name
                    if not existing.photo_url and photo:
                        existing.photo_url = photo

    return sorted(team_ids), coaches


def _normalize_career_entries(raw_career: Any) -> list[dict[str, Any]]:
    """Normalize API-Football career list into compact, deterministic dicts."""
    if not isinstance(raw_career, list):
        return []
    entries: list[dict[str, Any]] = []
    seen: set[tuple[int | None, str | None, str | None, str | None]] = set()
    for item in raw_career:
        if not isinstance(item, dict):
            continue
        team = item.get("team") if isinstance(item.get("team"), dict) else {}
        team_id = _safe_int(team.get("id"))
        team_name = _clean_str(team.get("name"))
        start = _normalize_iso_date(item.get("start")) or _clean_str(item.get("start"))
        end = _normalize_iso_date(item.get("end")) or _clean_str(item.get("end"))
        if team_id is None and team_name is None and start is None and end is None:
            continue
        key = (team_id, team_name, start, end)
        if key in seen:
            continue
        seen.add(key)
        entries.append(
            {
                "team_id": team_id,
                "team_name": team_name,
                "start": start,
                "end": end,
            }
        )
    return entries


def _merge_career_lists(
    left: list[dict[str, Any]],
    right: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return deduplicated union of two normalized career lists, newest stint first."""
    merged: list[dict[str, Any]] = []
    seen: set[tuple[int | None, str | None, str | None, str | None]] = set()
    for entry in left + right:
        key = (
            entry.get("team_id"),
            entry.get("team_name"),
            entry.get("start"),
            entry.get("end"),
        )
        if key in seen:
            continue
        seen.add(key)
        merged.append(entry)

    # Sort descending by start date (nulls last), then team_id for determinism
    merged.sort(
        key=lambda e: (
            e.get("start") or "",
            e.get("end") or "9999-99-99",
            e.get("team_id") or 0,
        ),
        reverse=True,
    )
    return merged


def _extract_coach_record(item: dict[str, Any]) -> dict[str, Any] | None:
    """Parse a single API-Football /coachs response item into an internal record."""
    coach_id = _safe_int(item.get("id"))
    if coach_id is None or coach_id <= 0:
        return None

    birth = item.get("birth") if isinstance(item.get("birth"), dict) else {}
    team = item.get("team") if isinstance(item.get("team"), dict) else {}
    career = _normalize_career_entries(item.get("career"))

    return {
        "coach_id": coach_id,
        "coach_name": _clean_str(item.get("name")),
        "firstname": _clean_str(item.get("firstname")),
        "lastname": _clean_str(item.get("lastname")),
        "age": _safe_int(item.get("age")),
        "birth_date": _normalize_iso_date(birth.get("date")) or _clean_str(birth.get("date")),
        "birth_place": _clean_str(birth.get("place")),
        "birth_country": _clean_str(birth.get("country")),
        "nationality": _clean_str(item.get("nationality")),
        "height_cm": parse_height_cm(item.get("height")),
        "weight_kg": parse_weight_kg(item.get("weight")),
        "photo_url": _clean_str(item.get("photo")),
        "current_team_id": _safe_int(team.get("id")),
        "current_team_name": _clean_str(team.get("name")),
        "_career": career,
    }


def _record_completeness(rec: dict[str, Any]) -> tuple[int, int]:
    scalar_fields = (
        "coach_name",
        "firstname",
        "lastname",
        "age",
        "birth_date",
        "birth_place",
        "birth_country",
        "nationality",
        "height_cm",
        "weight_kg",
        "photo_url",
        "current_team_id",
        "current_team_name",
    )
    non_null = sum(1 for k in scalar_fields if rec.get(k) is not None)
    return (non_null, len(rec.get("_career") or []))


def _merge_coach_records(existing: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    """Merge two parsed /coachs records for the same coach_id without losing information."""
    if _record_completeness(incoming) > _record_completeness(existing):
        primary, secondary = dict(incoming), existing
    else:
        primary, secondary = dict(existing), incoming

    for key in (
        "coach_name",
        "firstname",
        "lastname",
        "age",
        "birth_date",
        "birth_place",
        "birth_country",
        "nationality",
        "height_cm",
        "weight_kg",
        "photo_url",
        "current_team_id",
        "current_team_name",
    ):
        if primary.get(key) is None and secondary.get(key) is not None:
            primary[key] = secondary[key]

    primary["_career"] = _merge_career_lists(
        primary.get("_career") or [],
        secondary.get("_career") or [],
    )
    return primary


def _finalize_api_record(rec: dict[str, Any], fallback: SilverCoachFallback | None) -> dict[str, Any]:
    """Convert an internal merged API record into a flat COACHES_MASTER_COLUMNS row."""
    career: list[dict[str, Any]] = rec.get("_career") or []
    distinct_clubs: set[tuple[str, Any]] = set()
    valid_starts: list[str] = []

    for stint in career:
        tid = stint.get("team_id")
        tname = stint.get("team_name")
        if tid is not None:
            distinct_clubs.add(("id", tid))
        elif tname:
            distinct_clubs.add(("name", tname.lower()))
        start = stint.get("start")
        if isinstance(start, str) and _ISO_DATE_RE.match(start):
            valid_starts.append(start[:10])

    coach_name = rec.get("coach_name") or (fallback.coach_name if fallback else None)
    photo_url = rec.get("photo_url") or (fallback.photo_url if fallback else None)

    return {
        "coach_id": rec["coach_id"],
        "coach_name": coach_name,
        "firstname": rec.get("firstname"),
        "lastname": rec.get("lastname"),
        "age": rec.get("age"),
        "birth_date": rec.get("birth_date"),
        "birth_place": rec.get("birth_place"),
        "birth_country": rec.get("birth_country"),
        "nationality": rec.get("nationality"),
        "height_cm": rec.get("height_cm"),
        "weight_kg": rec.get("weight_kg"),
        "photo_url": photo_url,
        "current_team_id": rec.get("current_team_id"),
        "current_team_name": rec.get("current_team_name"),
        "career_clubs_count": len(distinct_clubs),
        "career_first_start": min(valid_starts) if valid_starts else None,
        "career_json": json.dumps(career, ensure_ascii=False, separators=(",", ":")),
    }


def _finalize_fallback_record(fallback: SilverCoachFallback) -> dict[str, Any]:
    """Build a minimal coaches_master row from coach_season_club.csv identity columns."""
    row: dict[str, Any] = {col: None for col in COACHES_MASTER_COLUMNS}
    row["coach_id"] = fallback.coach_id
    row["coach_name"] = fallback.coach_name
    row["photo_url"] = fallback.photo_url
    return row


def _iter_raw_coach_files(raw_coaches_dir: Path) -> list[Path]:
    root = Path(raw_coaches_dir)
    if not root.is_dir():
        return []
    team_files = sorted(root.glob("team_*.json"))
    coach_files = sorted(root.glob("coach_*.json"))
    return team_files + coach_files


def load_harvested_coach_records(raw_coaches_dir: Path) -> tuple[dict[int, dict[str, Any]], int]:
    """Load and deduplicate all raw /coachs JSON files from raw_coaches_dir."""
    records_by_id: dict[int, dict[str, Any]] = {}
    files = _iter_raw_coach_files(raw_coaches_dir)
    loaded_files = 0

    for path in files:
        payload = read_json_dict(path)
        if payload is None:
            continue
        loaded_files += 1
        response = payload.get("response")
        if not isinstance(response, list):
            continue
        for item in response:
            if not isinstance(item, dict):
                continue
            parsed = _extract_coach_record(item)
            if parsed is None:
                continue
            cid = parsed["coach_id"]
            if cid in records_by_id:
                records_by_id[cid] = _merge_coach_records(records_by_id[cid], parsed)
            else:
                records_by_id[cid] = parsed

    return records_by_id, loaded_files


def _write_csv_atomic(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for row in rows:
                writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})
        os.replace(tmp_path, path)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path.stat().st_size


def build_coaches_master(
    raw_coaches_dir: Path,
    out_file: Path,
    *,
    coach_silver_csv: Path | None = None,
    gzip_output: bool = False,
) -> CoachesMasterSummary:
    """Build deduplicated Silver coaches_master.csv(.gz) from Bronze raw_coaches + Silver fallback."""
    fallback_by_id: dict[int, SilverCoachFallback] = {}
    if coach_silver_csv is not None and Path(coach_silver_csv).is_file():
        _, fallback_by_id = read_coach_silver_identities(Path(coach_silver_csv))

    api_records, raw_files_loaded = load_harvested_coach_records(raw_coaches_dir)

    all_coach_ids = sorted(set(api_records.keys()) | set(fallback_by_id.keys()))
    rows: list[dict[str, Any]] = []
    api_enriched_count = 0
    fallback_only_count = 0

    for cid in all_coach_ids:
        if cid in api_records:
            rows.append(_finalize_api_record(api_records[cid], fallback_by_id.get(cid)))
            api_enriched_count += 1
        else:
            rows.append(_finalize_fallback_record(fallback_by_id[cid]))
            fallback_only_count += 1

    out_path = Path(out_file)
    out_bytes = _write_csv_atomic(out_path, COACHES_MASTER_COLUMNS, rows)

    gz_path: Path | None = None
    gz_bytes = 0
    if gzip_output:
        gz_path = out_path.with_name(f"{out_path.name}.gz")
        gz_bytes = _gzip_file_atomic(out_path, gz_path)

    return CoachesMasterSummary(
        total_coaches=len(rows),
        api_enriched_coaches=api_enriched_count,
        fallback_only_coaches=fallback_only_count,
        raw_files_loaded=raw_files_loaded,
        out_file=out_path,
        out_file_bytes=out_bytes,
        gz_file=gz_path,
        gz_file_bytes=gz_bytes,
    )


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


def harvest_coaches(
    client: ApiFootballClient,
    raw_coaches_dir: Path,
    team_ids: list[int],
    *,
    silver_coach_ids: list[int] | None = None,
    fetch_missing_by_id: bool = False,
    max_requests: int | None = None,
) -> dict[str, Any]:
    """Resumable Bronze harvester for /coachs?team={id} and optional /coachs?id={id}.

    Raises CircuitBreakerOpenError or RequestCapReachedError to caller for clean exit 0.
    """
    out_dir = Path(raw_coaches_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    requests_start = client.state.requests_made

    teams_fetched = 0
    teams_skipped = 0
    teams_restricted = 0
    teams_errors = 0

    total_teams = len(team_ids)
    for idx, team_id in enumerate(team_ids, start=1):
        target = out_dir / f"team_{team_id}.json"
        if read_json_dict(target) is not None:
            teams_skipped += 1
            continue

        _check_request_cap(client, requests_start, max_requests)
        try:
            payload = client.get_team_coaches(team_id)
        except PlanRestrictionError as exc:
            teams_restricted += 1
            print(
                f"[teams {idx}/{total_teams}] team={team_id} -> plan restricted, skipped ({exc})",
                flush=True,
            )
            continue
        except (CircuitBreakerOpenError, RequestCapReachedError):
            raise
        except ApiFootballError as exc:
            teams_errors += 1
            print(
                f"[teams {idx}/{total_teams}] team={team_id} -> API error, skipped ({exc})",
                file=sys.stderr,
                flush=True,
            )
            continue

        atomic_write_json(target, payload)
        teams_fetched += 1
        results = len(payload.get("response") or []) if isinstance(payload.get("response"), list) else 0
        print(
            f"[teams {idx}/{total_teams}] team={team_id} -> {results} coaches "
            f"(rem_day={client.state.remaining_day})",
            flush=True,
        )

    coaches_fetched = 0
    coaches_skipped = 0
    coaches_restricted = 0
    coaches_errors = 0

    if fetch_missing_by_id and silver_coach_ids:
        harvested_records, _ = load_harvested_coach_records(out_dir)
        missing_ids = sorted(cid for cid in silver_coach_ids if cid not in harvested_records)
        total_missing = len(missing_ids)

        for idx, coach_id in enumerate(missing_ids, start=1):
            target = out_dir / f"coach_{coach_id}.json"
            if read_json_dict(target) is not None:
                coaches_skipped += 1
                continue

            _check_request_cap(client, requests_start, max_requests)
            try:
                payload = client.get_coach_by_id(coach_id)
            except PlanRestrictionError as exc:
                coaches_restricted += 1
                print(
                    f"[coaches {idx}/{total_missing}] coach={coach_id} -> plan restricted, skipped ({exc})",
                    flush=True,
                )
                continue
            except (CircuitBreakerOpenError, RequestCapReachedError):
                raise
            except ApiFootballError as exc:
                coaches_errors += 1
                print(
                    f"[coaches {idx}/{total_missing}] coach={coach_id} -> API error, skipped ({exc})",
                    file=sys.stderr,
                    flush=True,
                )
                continue

            atomic_write_json(target, payload)
            coaches_fetched += 1
            print(
                f"[coaches {idx}/{total_missing}] coach={coach_id} -> saved "
                f"(rem_day={client.state.remaining_day})",
                flush=True,
            )

    return {
        "teams_total": total_teams,
        "teams_fetched": teams_fetched,
        "teams_skipped": teams_skipped,
        "teams_restricted": teams_restricted,
        "teams_errors": teams_errors,
        "coaches_fetched": coaches_fetched,
        "coaches_skipped": coaches_skipped,
        "coaches_restricted": coaches_restricted,
        "coaches_errors": coaches_errors,
        "requests_used": client.state.requests_made - requests_start,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Resumable /coachs?team={team_id} Bronze harvester and offline "
            "Silver coaches_master.csv(.gz) builder."
        ),
    )
    parser.add_argument(
        "--coach-silver-csv",
        type=Path,
        default=DEFAULT_COACH_SILVER_CSV,
        help=f"Input Silver coach_season_club.csv path (default: {DEFAULT_COACH_SILVER_CSV}).",
    )
    parser.add_argument(
        "--raw-coaches-dir",
        type=Path,
        default=DEFAULT_RAW_COACHES_DIR,
        help=f"Bronze raw coaches directory (default: {DEFAULT_RAW_COACHES_DIR}).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help=f"Output Silver coaches_master.csv path (default: {DEFAULT_OUT_FILE}).",
    )
    parser.add_argument(
        "--gzip",
        action="store_true",
        help="Also emit a gzip-compressed copy (<out-file>.gz).",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip API harvesting and build coaches_master.csv purely from local Bronze files.",
    )
    parser.add_argument(
        "--fetch-missing-by-id",
        action="store_true",
        help="After /coachs?team=..., also query /coachs?id=... for coach_id_identity still missing.",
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
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.max_requests is not None and args.max_requests < 1:
        print(
            f"Error: --max-requests must be >= 1, got {args.max_requests}.",
            file=sys.stderr,
            flush=True,
        )
        return 1

    silver_path = Path(args.coach_silver_csv)
    team_ids: list[int] = []
    silver_coaches: dict[int, SilverCoachFallback] = {}

    if silver_path.is_file():
        team_ids, silver_coaches = read_coach_silver_identities(silver_path)
    elif not args.offline:
        print(
            f"Error: --coach-silver-csv not found: {silver_path}",
            file=sys.stderr,
            flush=True,
        )
        return 1
    else:
        print(
            f"Warning: --coach-silver-csv not found ({silver_path}); building from raw_coaches only.",
            file=sys.stderr,
            flush=True,
        )

    if not args.offline:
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
            harvest_stats = harvest_coaches(
                client=client,
                raw_coaches_dir=args.raw_coaches_dir,
                team_ids=team_ids,
                silver_coach_ids=sorted(silver_coaches.keys()),
                fetch_missing_by_id=args.fetch_missing_by_id,
                max_requests=args.max_requests,
            )
        except CircuitBreakerOpenError as exc:
            print(
                f"Coaches harvest paused by circuit breaker ({exc}). "
                f"requests={client.state.requests_made} | rem_day={client.state.remaining_day}",
                flush=True,
            )
            return 0
        except RequestCapReachedError as exc:
            print(
                f"Coaches harvest paused by --max-requests ({exc}). "
                f"requests={client.state.requests_made} | rem_day={client.state.remaining_day}",
                flush=True,
            )
            return 0

        print(
            f"Coaches harvest summary: teams_fetched={harvest_stats['teams_fetched']}, "
            f"teams_skipped={harvest_stats['teams_skipped']}, "
            f"coaches_fetched={harvest_stats['coaches_fetched']} | "
            f"requests={harvest_stats['requests_used']} | rem_day={client.state.remaining_day}",
            flush=True,
        )

    summary = build_coaches_master(
        raw_coaches_dir=args.raw_coaches_dir,
        out_file=args.out_file,
        coach_silver_csv=silver_path if silver_path.is_file() else None,
        gzip_output=args.gzip,
    )

    print("=== Coaches Master Silver Build Summary ===", flush=True)
    print(f"Total coaches:                  {summary.total_coaches}", flush=True)
    print(f"API-enriched coaches:           {summary.api_enriched_coaches}", flush=True)
    print(f"Fallback-only coaches:          {summary.fallback_only_coaches}", flush=True)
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
