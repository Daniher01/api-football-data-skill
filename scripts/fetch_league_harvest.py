#!/usr/bin/env python3
"""Atomic, resumable bulk competition-season harvester for API-Football v3."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.aggregator import infer_current_season
from scripts.client import (
    ApiFootballClient,
    ApiFootballError,
    CircuitBreakerOpenError,
    PlanRestrictionError,
    load_api_key,
)
from scripts.raw_store import DEFAULT_RAW_DIR, slugify


DEFAULT_CONFIG_PATH = Path("config") / "competitions.json"
DEFAULT_DELAY_SECONDS = 0.25
DEFAULT_DAILY_RESERVE = 50
COMPLETE_MARKER_NAME = "_harvest_complete.json"


def atomic_write_json(path: Path, payload: dict[str, Any]) -> Path:
    """Atomically write compact JSON via a sibling .tmp file and os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        tmp_path.write_text(serialized, encoding="utf-8")
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path


def read_json_dict(path: Path) -> dict[str, Any] | None:
    """Read a JSON object from disk, returning None if missing or invalid."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def load_competitions_config(config_path: Path) -> tuple[int, list[dict[str, Any]]]:
    """Load default_last_n_seasons and competition entries from JSON config."""
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid competitions config at {config_path}: expected JSON object.")
    default_last_n = int(raw.get("default_last_n_seasons", 6))
    if default_last_n < 1:
        raise ValueError(f"default_last_n_seasons must be >= 1, got {default_last_n}.")
    competitions = raw.get("competitions")
    if not isinstance(competitions, list):
        raise ValueError(f"Invalid competitions config at {config_path}: 'competitions' must be a list.")
    return default_last_n, competitions


def resolve_seasons(
    seasons_arg: str | None,
    default_last_n: int,
    current_season: int | None = None,
) -> list[int]:
    """Resolve target season start years from --seasons or config default."""
    if seasons_arg:
        parsed: list[int] = []
        for part in seasons_arg.split(","):
            cleaned = part.strip()
            if not cleaned:
                continue
            if not cleaned.isdigit():
                raise ValueError(
                    f"Invalid season value: {cleaned!r}. Expected 4-digit years like 2021,2022,2023."
                )
            parsed.append(int(cleaned))
        if not parsed:
            raise ValueError("No valid seasons provided in --seasons.")
        return sorted(set(parsed))

    active = current_season if current_season is not None else infer_current_season()
    return list(range(active - default_last_n + 1, active + 1))


def filter_competitions(
    competitions: list[dict[str, Any]],
    tiers_arg: str | None,
) -> list[dict[str, Any]]:
    """Optionally filter competitions by a comma-separated list of tier names."""
    if not tiers_arg:
        return list(competitions)
    allowed = {part.strip() for part in tiers_arg.split(",") if part.strip()}
    if not allowed:
        return list(competitions)
    return [comp for comp in competitions if str(comp.get("tier", "")).strip() in allowed]


def extract_unique_teams(pages: list[dict[str, Any]], league_id: int) -> dict[int, str]:
    """Extract unique {team_id: team_name} seen across saved /players pages for a league."""
    teams: dict[int, str] = {}
    for page_payload in pages:
        response = page_payload.get("response") or []
        if not isinstance(response, list):
            continue
        for entry in response:
            if not isinstance(entry, dict):
                continue
            stats_list = entry.get("statistics") or []
            if not isinstance(stats_list, list):
                continue
            for stat in stats_list:
                if not isinstance(stat, dict):
                    continue
                stat_league = stat.get("league") or {}
                stat_league_id = stat_league.get("id")
                if stat_league_id is not None:
                    try:
                        if int(stat_league_id) != league_id:
                            continue
                    except (TypeError, ValueError):
                        continue
                team = stat.get("team") or {}
                raw_tid = team.get("id")
                if raw_tid is None:
                    continue
                try:
                    tid = int(raw_tid)
                except (TypeError, ValueError):
                    continue
                tname = str(team.get("name") or "").strip()
                if tid not in teams or (not teams[tid] and tname):
                    teams[tid] = tname or f"team-{tid}"
    return dict(sorted(teams.items()))


def _existing_team_stats_path(league_dir: Path, team_id: int, preferred_path: Path) -> Path | None:
    """Return an existing valid team_statistics.json path for team_id if already on disk."""
    if read_json_dict(preferred_path) is not None:
        return preferred_path
    if not league_dir.is_dir():
        return None
    for candidate in sorted(league_dir.glob(f"club={team_id}_*/team_statistics.json")):
        if read_json_dict(candidate) is not None:
            return candidate
    return None


def _parse_total_pages(page1_payload: dict[str, Any]) -> int:
    paging = page1_payload.get("paging")
    if isinstance(paging, dict):
        raw_total = paging.get("total")
        try:
            total = int(raw_total)
            if total >= 1:
                return total
        except (TypeError, ValueError):
            pass
    return 1


def harvest_competition_season(
    client: ApiFootballClient,
    raw_dir: Path,
    competition: dict[str, Any],
    season: int,
    *,
    skip_injuries: bool = False,
    skip_team_context: bool = False,
    refresh: bool = False,
) -> dict[str, Any]:
    """Harvest a single (competition, season) atomically and idempotently.

    Raises CircuitBreakerOpenError or PlanRestrictionError to the caller without
    writing _harvest_complete.json.
    """
    league_id = int(competition["id"])
    league_name = str(competition.get("name") or f"league-{league_id}")
    league_slug = slugify(league_name, fallback="league")

    league_dir = Path(raw_dir) / f"season={season}" / f"league={league_id}_{league_slug}"
    marker_path = league_dir / COMPLETE_MARKER_NAME

    if not refresh and read_json_dict(marker_path) is not None:
        return {
            "status": "skipped",
            "league_id": league_id,
            "league_slug": league_slug,
            "season": season,
            "pages": 0,
            "clubs": 0,
            "injuries": "skipped",
        }

    pages_dir = league_dir / "players_pages"

    # 1. Fetch or resume page 1 to discover paging.total
    page1_path = pages_dir / "page_001.json"
    page1_payload = None if refresh else read_json_dict(page1_path)
    if page1_payload is None:
        page1_payload = client.get_league_players_page(league_id=league_id, season=season, page=1)
        atomic_write_json(page1_path, page1_payload)

    total_pages = _parse_total_pages(page1_payload)
    pages_data: list[dict[str, Any]] = [page1_payload]

    # 2. Fetch or resume remaining player pages
    for page_num in range(2, total_pages + 1):
        page_path = pages_dir / f"page_{page_num:03d}.json"
        page_payload = None if refresh else read_json_dict(page_path)
        if page_payload is None:
            page_payload = client.get_league_players_page(
                league_id=league_id,
                season=season,
                page=page_num,
            )
            atomic_write_json(page_path, page_payload)
        pages_data.append(page_payload)

    # 3. Fetch or resume league injuries
    if not skip_injuries:
        injuries_path = league_dir / "injuries.json"
        if refresh or read_json_dict(injuries_path) is None:
            injuries_payload = client.get_league_injuries(league_id=league_id, season=season)
            atomic_write_json(injuries_path, injuries_payload)
        injuries_status = "OK"
    else:
        injuries_status = "skipped"

    # 4. Collect unique clubs from all saved player pages and fetch missing team_statistics
    teams = extract_unique_teams(pages_data, league_id=league_id)
    if not skip_team_context:
        for team_id, team_name in teams.items():
            team_slug = slugify(team_name, fallback="club")
            target_path = league_dir / f"club={team_id}_{team_slug}" / "team_statistics.json"
            if not refresh and _existing_team_stats_path(league_dir, team_id, target_path) is not None:
                continue
            team_payload = client.get_team_statistics_raw(
                team_id=team_id,
                league_id=league_id,
                season=season,
            )
            atomic_write_json(target_path, team_payload)

    # 5. All components succeeded — atomically write completion marker
    marker_payload: dict[str, Any] = {
        "league_id": league_id,
        "league_name": league_name,
        "league_slug": league_slug,
        "country": competition.get("country", ""),
        "type": competition.get("type", ""),
        "tier": competition.get("tier", ""),
        "season": season,
        "pages_total": total_pages,
        "clubs_count": len(teams),
        "injuries_fetched": not skip_injuries,
        "team_context_fetched": not skip_team_context,
        "completed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    atomic_write_json(marker_path, marker_payload)

    return {
        "status": "completed",
        "league_id": league_id,
        "league_slug": league_slug,
        "season": season,
        "pages": total_pages,
        "clubs": len(teams),
        "injuries": injuries_status,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Atomic, resumable bulk competition-season harvester for API-Football v3.",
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
        "--tiers",
        type=str,
        default=None,
        help="Optional comma-separated tier filter (e.g. top_5_europe,south_america).",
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
        "--skip-injuries",
        action="store_true",
        help="Skip fetching /injuries per competition-season.",
    )
    parser.add_argument(
        "--skip-team-context",
        action="store_true",
        help="Skip fetching /teams/statistics for clubs discovered in player pages.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Re-fetch competition-seasons even if _harvest_complete.json already exists.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    try:
        default_last_n, all_competitions = load_competitions_config(args.config)
        competitions = filter_competitions(all_competitions, args.tiers)
        seasons = resolve_seasons(args.seasons, default_last_n=default_last_n)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"Error loading configuration/arguments: {exc}", file=sys.stderr, flush=True)
        return 1

    if not competitions:
        print("No competitions matched the selected configuration/tiers.", file=sys.stderr, flush=True)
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
    completed_count = 0
    requests_start = client.state.requests_made

    for idx, (comp, season) in enumerate(work_items, start=1):
        league_id = int(comp["id"])
        league_slug = slugify(str(comp.get("name") or f"league-{league_id}"), fallback="league")

        try:
            result = harvest_competition_season(
                client=client,
                raw_dir=args.raw_dir,
                competition=comp,
                season=season,
                skip_injuries=args.skip_injuries,
                skip_team_context=args.skip_team_context,
                refresh=args.refresh,
            )
        except CircuitBreakerOpenError as exc:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"paused by circuit breaker ({exc})",
                flush=True,
            )
            print(
                f"Completed: {completed_count}/{total_items} competition-seasons | "
                f"Requests this run: {client.state.requests_made - requests_start} | "
                f"Remaining day: {client.state.remaining_day}",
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

        completed_count += 1
        if result["status"] == "skipped":
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"already complete, skipped (0 API calls)",
                flush=True,
            )
        else:
            print(
                f"[{idx}/{total_items}] season={season} league={league_id}_{league_slug} -> "
                f"{result['pages']} pages, {result['clubs']} clubs, "
                f"injuries {result['injuries']} (rem_day={client.state.remaining_day})",
                flush=True,
            )

    print(
        f"Completed: {completed_count}/{total_items} competition-seasons | "
        f"Requests this run: {client.state.requests_made - requests_start} | "
        f"Remaining day: {client.state.remaining_day}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
