#!/usr/bin/env python3
"""Resumable /teams Bronze harvester and offline clubs_master / league_teams_season Silver builder.

Reads competition definitions from `config/competitions.json`, atomically caches
raw API-Football v3 `/teams?league={league_id}&season={season}` responses into
Bronze `raw_teams/season=<year>/league=<id>_<slug>.json`, and builds:
  - `clubs_master.csv(.gz)`: deduplicated master metadata per club (team + venue)
  - `league_teams_season.csv(.gz)`: per-(season, league, team) membership table
"""

from __future__ import annotations

import argparse
import csv
import json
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
from scripts.fetch_league_harvest import (
    DEFAULT_CONFIG_PATH,
    atomic_write_json,
    load_competitions_config,
    read_json_dict,
    resolve_seasons,
)
from scripts.raw_store import slugify


DEFAULT_SEASONS = "2021,2022,2023,2024,2025,2026"
DEFAULT_RAW_TEAMS_DIR = Path("raw_teams")
DEFAULT_MASTER_OUT = Path("history_coach_data") / "silver" / "clubs_master.csv"
DEFAULT_SEASON_OUT = Path("history_coach_data") / "silver" / "league_teams_season.csv"
DEFAULT_DELAY_SECONDS = 0.22
DEFAULT_MIN_REMAINING_DAY = 200

CLUBS_MASTER_COLUMNS: list[str] = [
    "team_id",
    "team_name",
    "team_code",
    "country",
    "founded",
    "is_national",
    "logo_url",
    "venue_id",
    "venue_name",
    "venue_address",
    "venue_city",
    "venue_capacity",
    "venue_surface",
    "venue_image_url",
    "seasons_seen_count",
    "first_season_seen",
    "last_season_seen",
    "leagues_seen_json",
]

LEAGUE_TEAMS_SEASON_COLUMNS: list[str] = [
    "season",
    "league_id",
    "league_name",
    "league_country",
    "team_id",
    "team_name",
    "team_code",
    "country",
    "founded",
    "venue_id",
    "venue_name",
    "venue_city",
    "venue_capacity",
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


def _fmt_bool(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return ""


def _write_csv_atomic(path: Path, columns: list[str], rows: list[dict[str, str]], write_gzip: bool) -> tuple[int, int]:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.tmp.{os.getpid()}"
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp_path, path)
    csv_bytes = path.stat().st_size
    gz_bytes = 0
    if write_gzip:
        gz_path = path.with_name(f"{path.name}.gz")
        _gzip_file_atomic(path, gz_path)
        gz_bytes = gz_path.stat().st_size
    return csv_bytes, gz_bytes


def harvest_teams(
    *,
    config_path: Path,
    seasons_arg: str,
    raw_dir: Path,
    client: ApiFootballClient,
    force: bool = False,
) -> dict[str, int]:
    default_last_n, competitions = load_competitions_config(config_path)
    seasons = resolve_seasons(seasons_arg, default_last_n=default_last_n)

    stats = {"total_pairs": len(competitions) * len(seasons), "cached": 0, "fetched": 0, "errors": 0, "stopped_quota": 0}
    done = 0

    for season in seasons:
        season_dir = raw_dir / f"season={season}"
        season_dir.mkdir(parents=True, exist_ok=True)
        for comp in competitions:
            done += 1
            league_id = int(comp["id"])
            league_name = str(comp.get("name") or f"league_{league_id}")
            league_country = str(comp.get("country") or "")
            out_path = season_dir / f"league={league_id}_{slugify(league_name)}.json"

            if not force and out_path.is_file():
                existing = read_json_dict(out_path)
                if existing is not None and isinstance(existing.get("response"), list):
                    stats["cached"] += 1
                    continue

            try:
                payload = client.get_league_teams(league_id=league_id, season=season)
                enriched = {
                    "meta": {
                        "season": season,
                        "league_id": league_id,
                        "league_name": league_name,
                        "league_country": league_country,
                    },
                    "results": payload.get("results"),
                    "errors": payload.get("errors"),
                    "response": payload.get("response") or [],
                }
                atomic_write_json(out_path, enriched)
                stats["fetched"] += 1
                if stats["fetched"] % 25 == 0 or done == stats["total_pairs"]:
                    print(
                        f"  [teams] {done}/{stats['total_pairs']} | fetched={stats['fetched']} "
                        f"cached={stats['cached']} errors={stats['errors']} "
                        f"rem_day={client.state.remaining_day}",
                        flush=True,
                    )
            except CircuitBreakerOpenError as exc:
                print(f"  [teams] Stopped by circuit breaker/quota: {exc}", flush=True)
                stats["stopped_quota"] = 1
                return stats
            except (PlanRestrictionError, ApiFootballError) as exc:
                stats["errors"] += 1
                print(f"  [teams] WARN league={league_id} season={season}: {exc}", flush=True)

    return stats


def build_teams_silver(
    *,
    raw_dir: Path,
    master_out: Path,
    season_out: Path,
    write_gzip: bool = True,
) -> dict[str, Any]:
    raw_files = sorted(raw_dir.glob("season=*/league=*.json"))
    season_rows: list[dict[str, str]] = []
    seen_season_keys: set[tuple[int, int, int]] = set()

    master_by_team: dict[int, dict[str, Any]] = {}
    seasons_by_team: dict[int, set[int]] = {}
    leagues_by_team: dict[int, set[int]] = {}

    for path in raw_files:
        doc = read_json_dict(path)
        if not doc:
            continue
        meta = doc.get("meta") or {}
        season = _safe_int(meta.get("season"))
        league_id = _safe_int(meta.get("league_id"))
        league_name = _clean_str(meta.get("league_name"))
        league_country = _clean_str(meta.get("league_country"))
        if season is None or league_id is None:
            continue

        for entry in doc.get("response") or []:
            if not isinstance(entry, dict):
                continue
            team = entry.get("team") or {}
            venue = entry.get("venue") or {}
            team_id = _safe_int(team.get("id"))
            if team_id is None:
                continue

            key = (season, league_id, team_id)
            if key not in seen_season_keys:
                seen_season_keys.add(key)
                season_rows.append(
                    {
                        "season": str(season),
                        "league_id": str(league_id),
                        "league_name": league_name,
                        "league_country": league_country,
                        "team_id": str(team_id),
                        "team_name": _clean_str(team.get("name")),
                        "team_code": _clean_str(team.get("code")),
                        "country": _clean_str(team.get("country")),
                        "founded": _fmt_int(_safe_int(team.get("founded"))),
                        "venue_id": _fmt_int(_safe_int(venue.get("id"))),
                        "venue_name": _clean_str(venue.get("name")),
                        "venue_city": _clean_str(venue.get("city")),
                        "venue_capacity": _fmt_int(_safe_int(venue.get("capacity"))),
                    }
                )

            seasons_by_team.setdefault(team_id, set()).add(season)
            leagues_by_team.setdefault(team_id, set()).add(league_id)

            prev = master_by_team.get(team_id)
            if prev is None or season >= prev["_season"]:
                master_by_team[team_id] = {
                    "_season": season,
                    "team_id": str(team_id),
                    "team_name": _clean_str(team.get("name")),
                    "team_code": _clean_str(team.get("code")),
                    "country": _clean_str(team.get("country")),
                    "founded": _fmt_int(_safe_int(team.get("founded"))),
                    "is_national": _fmt_bool(team.get("national")),
                    "logo_url": _clean_str(team.get("logo")),
                    "venue_id": _fmt_int(_safe_int(venue.get("id"))),
                    "venue_name": _clean_str(venue.get("name")),
                    "venue_address": _clean_str(venue.get("address")),
                    "venue_city": _clean_str(venue.get("city")),
                    "venue_capacity": _fmt_int(_safe_int(venue.get("capacity"))),
                    "venue_surface": _clean_str(venue.get("surface")),
                    "venue_image_url": _clean_str(venue.get("image")),
                }

    master_rows: list[dict[str, str]] = []
    for team_id in sorted(master_by_team):
        rec = dict(master_by_team[team_id])
        rec.pop("_season", None)
        s_list = sorted(seasons_by_team[team_id])
        l_list = sorted(leagues_by_team[team_id])
        rec["seasons_seen_count"] = str(len(s_list))
        rec["first_season_seen"] = str(s_list[0])
        rec["last_season_seen"] = str(s_list[-1])
        rec["leagues_seen_json"] = json.dumps(l_list, separators=(",", ":"))
        master_rows.append(rec)

    season_rows.sort(key=lambda r: (int(r["season"]), int(r["league_id"]), int(r["team_id"])))

    m_bytes, m_gz = _write_csv_atomic(master_out, CLUBS_MASTER_COLUMNS, master_rows, write_gzip)
    s_bytes, s_gz = _write_csv_atomic(season_out, LEAGUE_TEAMS_SEASON_COLUMNS, season_rows, write_gzip)
    return {
        "raw_files": len(raw_files),
        "master_rows": len(master_rows),
        "master_bytes": m_bytes,
        "master_gz_bytes": m_gz,
        "season_rows": len(season_rows),
        "season_bytes": s_bytes,
        "season_gz_bytes": s_gz,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Harvest /teams metadata and build clubs Silver tables.")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    parser.add_argument("--seasons", default=DEFAULT_SEASONS)
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_TEAMS_DIR)
    parser.add_argument("--master-out", type=Path, default=DEFAULT_MASTER_OUT)
    parser.add_argument("--season-out", type=Path, default=DEFAULT_SEASON_OUT)
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECONDS)
    parser.add_argument("--min-remaining-day", type=int, default=DEFAULT_MIN_REMAINING_DAY)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--gzip", action="store_true")
    args = parser.parse_args(argv)

    if not args.build_only:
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
        h_stats = harvest_teams(
            config_path=args.config,
            seasons_arg=args.seasons,
            raw_dir=args.raw_dir,
            client=client,
            force=args.force,
        )
        print(f"[teams] Harvest complete: {h_stats}", flush=True)

    summary = build_teams_silver(
        raw_dir=args.raw_dir,
        master_out=args.master_out,
        season_out=args.season_out,
        write_gzip=args.gzip,
    )
    print(
        f"[teams] Silver built: {summary['master_rows']:,} clubs ({_format_bytes(summary['master_bytes'])}) | "
        f"{summary['season_rows']:,} league-season rows ({_format_bytes(summary['season_bytes'])})",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
