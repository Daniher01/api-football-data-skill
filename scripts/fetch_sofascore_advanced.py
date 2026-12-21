#!/usr/bin/env python3
"""Resumable Sofascore Nivel 1 advanced stats harvester (Phase A -> B -> C).

Fetches season-level advanced player statistics (Opta/Sofascore Nivel 1) via
Sofascore's paginated tournament statistics endpoint:
  /unique-tournament/{tid}/season/{sid}/statistics

Fields collected:
  - expectedGoals, expectedAssists
  - bigChancesCreated, bigChancesMissed
  - accurateLongBalls, accurateLongBallsPercentage
  - accurateCrosses, accurateCrossesPercentage
  - aerialDuelsWon, aerialDuelsWonPercentage
  - groundDuelsWon, groundDuelsWonPercentage
  - touches, minutesPlayed, appearances

Execution order (strictly resumable):
  - Phase A: 2026 (2026/27)
  - Phase B: 2025, 2024
  - Phase C: 2023, 2022, 2021

Safeguards:
  - Strict Circuit Breaker: aborts immediately with exit code 42 on HTTP 403/429.
  - Daily request budget (`--max-requests`, default 160) to stay well below
    Sofascore's 24h IP rate limit.
  - Local cache of `/unique-tournament/{tid}/seasons` so season lookup costs
    0 requests on subsequent days.
  - Atomic writes (`.tmp` -> rename) so interrupted runs never corrupt JSON files.

Requires `curl_cffi`:
  uv run --isolated --no-project --with curl_cffi python3 scripts/fetch_sofascore_advanced.py \
    --config config/sofascore_advanced_leagues.json \
    --raw-dir /path/to/football-data-lake/raw \
    --max-requests 160
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from curl_cffi import requests

RATE_LIMIT_EXIT_CODE = 42

HEADERS = {
    "Referer": "https://www.sofascore.com/",
    "Origin": "https://www.sofascore.com",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
}

ADVANCED_FIELDS = ",".join(
    [
        "expectedGoals",
        "expectedAssists",
        "bigChancesCreated",
        "bigChancesMissed",
        "accurateLongBalls",
        "accurateLongBallsPercentage",
        "accurateCrosses",
        "accurateCrossesPercentage",
        "aerialDuelsWon",
        "aerialDuelsWonPercentage",
        "groundDuelsWon",
        "groundDuelsWonPercentage",
        "touches",
        "minutesPlayed",
        "appearances",
    ]
)


class CircuitOpenError(RuntimeError):
    """Raised immediately on HTTP 403/429."""

    def __init__(self, status_code: int, url: str) -> None:
        self.status_code = status_code
        super().__init__(f"Circuit OPEN (HTTP {status_code}) on {url}")


class RequestBudget:
    def __init__(self, max_requests: int, delay: float) -> None:
        self.max_requests = max_requests
        self.delay = max(0.5, delay)
        self.used = 0

    def remaining(self) -> int:
        return max(0, self.max_requests - self.used)

    def get_json(self, url: str) -> dict[str, Any] | None:
        resp = requests.get(url, headers=HEADERS, impersonate="chrome", timeout=25)
        self.used += 1
        if resp.status_code in (403, 429):
            raise CircuitOpenError(resp.status_code, url)
        time.sleep(self.delay)
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            raise RuntimeError(f"Unexpected HTTP {resp.status_code} for {url}")
        return resp.json()


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def _get_seasons_cached(
    tid: int,
    cache_dir: Path,
    budget: RequestBudget,
) -> list[dict[str, Any]]:
    cache_file = cache_dir / f"{tid}.json"
    if cache_file.is_file():
        data = json.loads(cache_file.read_text(encoding="utf-8"))
        return data.get("seasons") or []

    url = f"https://www.sofascore.com/api/v1/unique-tournament/{tid}/seasons"
    payload = budget.get_json(url) or {}
    seasons = payload.get("seasons") or []
    _atomic_write_json(
        cache_file,
        {
            "tournament_id": tid,
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
            "seasons": seasons,
        },
    )
    return seasons


def _match_season(seasons: list[dict[str, Any]], target_year: int) -> dict[str, Any] | None:
    yy = str(target_year)[2:]
    yy_next = str(target_year + 1)[2:]
    split_short = f"{yy}/{yy_next}"
    split_long = f"{target_year}/{target_year + 1}"
    single = str(target_year)

    for s in seasons:
        yr = str(s.get("year") or "").strip()
        if yr in (split_short, split_long, single):
            return s
    return None


def _target_file(base_dir: Path, season: int, league: dict[str, Any]) -> Path:
    return (
        base_dir
        / f"season={season}"
        / f"league={league['af_league_id']}_{league['slug']}"
        / "advanced.json"
    )


def harvest_league_season(
    league: dict[str, Any],
    season: int,
    base_dir: Path,
    cache_dir: Path,
    budget: RequestBudget,
    *,
    force: bool = False,
) -> tuple[str, int]:
    """Harvest one (league, season). Returns (status, records_count)."""
    out_file = _target_file(base_dir, season, league)
    if out_file.is_file() and not force:
        return "skipped", 0

    tid = int(league["sofascore_tournament_id"])
    seasons = _get_seasons_cached(tid, cache_dir, budget)
    matched = _match_season(seasons, season)

    if not matched:
        _atomic_write_json(
            out_file,
            {
                "source": "sofascore_advanced",
                "status": "season_not_found",
                "af_league_id": league["af_league_id"],
                "af_league_name": league["af_league_name"],
                "country": league["country"],
                "season": season,
                "sofascore_tournament_id": tid,
                "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
                "records_count": 0,
                "records": [],
            },
        )
        print(
            f"[no-season] S={season} AF={league['af_league_id']} "
            f"({league['country']} - {league['af_league_name']}) tid={tid}"
        )
        return "no_season", 0

    sid = int(matched["id"])
    sf_year = str(matched.get("year") or "")
    records: list[dict[str, Any]] = []
    offset = 0
    limit = 100
    req_start = budget.used

    while True:
        url = (
            f"https://www.sofascore.com/api/v1/unique-tournament/{tid}"
            f"/season/{sid}/statistics"
            f"?limit={limit}&offset={offset}&accumulation=total"
            f"&order=-minutesPlayed&fields={ADVANCED_FIELDS}"
        )
        payload = budget.get_json(url)
        if not payload:
            break
        results = payload.get("results") or []
        if not results:
            break
        records.extend(results)
        pages = int(payload.get("pages") or 1)
        current_page = (offset // limit) + 1
        if current_page >= pages or len(results) < limit:
            break
        offset += limit

    req_spent = budget.used - req_start
    xg_non_null = sum(1 for r in records if r.get("expectedGoals") is not None)
    touches_non_null = sum(1 for r in records if r.get("touches") is not None)

    _atomic_write_json(
        out_file,
        {
            "source": "sofascore_advanced",
            "status": "ok",
            "af_league_id": league["af_league_id"],
            "af_league_name": league["af_league_name"],
            "country": league["country"],
            "tier": league.get("tier", ""),
            "season": season,
            "sofascore_tournament_id": tid,
            "sofascore_season_id": sid,
            "sofascore_year": sf_year,
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
            "requests_made": req_spent,
            "records_count": len(records),
            "xg_coverage_count": xg_non_null,
            "touches_coverage_count": touches_non_null,
            "records": records,
        },
    )
    print(
        f"[ok] S={season} ({sf_year}) AF={league['af_league_id']:3d} "
        f"({league['country']} - {league['af_league_name']}): "
        f"{len(records)} rows (xG={xg_non_null}, touches={touches_non_null}) "
        f"in {req_spent} reqs [budget {budget.used}/{budget.max_requests}]"
    )
    return "ok", len(records)


def _summarize_progress(
    base_dir: Path,
    phases_map: dict[str, list[int]],
    leagues: list[dict[str, Any]],
) -> str:
    parts: list[str] = []
    for phase_name in ("A", "B", "C"):
        seasons = phases_map.get(phase_name) or []
        total = len(seasons) * len(leagues)
        done = sum(
            1
            for s in seasons
            for lg in leagues
            if _target_file(base_dir, s, lg).is_file()
        )
        parts.append(f"Phase {phase_name} ({','.join(map(str, seasons))}): {done}/{total}")
    return " | ".join(parts)


def _format_summary_table(
    base_dir: Path,
    phases_map: dict[str, list[int]],
    leagues: list[dict[str, Any]],
) -> str:
    lines = [
        "| Fase | Temporadas | Progreso | Filas | Con `xG` | Con `touches` |",
        "|---|---|---|---|---|---|",
    ]
    for phase_name in ("A", "B", "C"):
        seasons = phases_map.get(phase_name) or []
        total = len(seasons) * len(leagues)
        done = 0
        rows = 0
        xg_rows = 0
        touches_rows = 0
        for s in seasons:
            for lg in leagues:
                f = _target_file(base_dir, s, lg)
                if f.is_file():
                    done += 1
                    try:
                        d = json.loads(f.read_text(encoding="utf-8"))
                        rows += int(d.get("records_count") or 0)
                        xg_rows += int(d.get("xg_coverage_count") or 0)
                        touches_rows += int(d.get("touches_coverage_count") or 0)
                    except Exception:
                        pass
        pct = int(round((done / total) * 100)) if total else 0
        seasons_label = ", ".join(str(s) for s in seasons)
        lines.append(
            f"| **Fase {phase_name}** | `{seasons_label}` | **{done} / {total}** ({pct}%) | "
            f"{rows:,} | {xg_rows:,} | {touches_rows:,} |"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Resumable Sofascore Nivel 1 advanced stats harvester (Phase A -> B -> C)."
    )
    parser.add_argument(
        "--config",
        type=Path,
        required=True,
        help="Path to config/sofascore_advanced_leagues.json.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        required=True,
        help="Path to football-data-lake/raw directory.",
    )
    parser.add_argument(
        "--phases",
        type=str,
        default="A,B,C",
        help="Comma-separated phases to harvest in order (default: A,B,C).",
    )
    parser.add_argument(
        "--max-requests",
        type=int,
        default=160,
        help="Maximum HTTP requests for this run (default: 160).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.2,
        help="Delay in seconds between HTTP requests (default: 1.2).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-fetch even if advanced.json already exists.",
    )
    parser.add_argument(
        "--summary-only",
        action="store_true",
        help="Print the current Markdown progress table without making HTTP requests.",
    )
    args = parser.parse_args(argv)

    cfg = json.loads(args.config.read_text(encoding="utf-8"))
    phases_map: dict[str, list[int]] = cfg["phases"]
    leagues: list[dict[str, Any]] = cfg["leagues"]
    selected_phases = [p.strip().upper() for p in args.phases.split(",") if p.strip()]

    base_dir = args.raw_dir / "_sofascore_advanced"
    if args.summary_only:
        print(_format_summary_table(base_dir, phases_map, leagues))
        return 0
    cache_dir = base_dir / "_seasons_cache"
    budget = RequestBudget(max_requests=max(10, args.max_requests), delay=args.delay)

    fetched_count = 0
    total_rows = 0
    stopped_by_budget = False

    try:
        for phase in selected_phases:
            seasons = phases_map.get(phase) or []
            for season in seasons:
                for league in leagues:
                    out_file = _target_file(base_dir, season, league)
                    if out_file.is_file() and not args.force:
                        continue
                    # Reserve ~10 requests headroom before starting a new league-season
                    # so we stay safely within max_requests without partial writes.
                    if budget.used > 0 and budget.remaining() < 10:
                        stopped_by_budget = True
                        break
                    status, rows = harvest_league_season(
                        league,
                        season,
                        base_dir,
                        cache_dir,
                        budget,
                        force=args.force,
                    )
                    if status in ("ok", "no_season"):
                        fetched_count += 1
                        total_rows += rows
                if stopped_by_budget:
                    break
            if stopped_by_budget:
                break
    except CircuitOpenError as exc:
        print(f"[RATE_LIMITED] {exc}", file=sys.stderr)
        print(f"Progress: {_summarize_progress(base_dir, phases_map, leagues)}")
        print("\n" + _format_summary_table(base_dir, phases_map, leagues))
        return RATE_LIMIT_EXIT_CODE

    summary = _summarize_progress(base_dir, phases_map, leagues)
    stop_reason = "budget reached" if stopped_by_budget else "all selected targets complete"
    print(
        f"Done ({stop_reason}): {fetched_count} league-seasons fetched | "
        f"{total_rows} rows | {budget.used}/{budget.max_requests} reqs"
    )
    print(f"Progress: {summary}")
    print("\n" + _format_summary_table(base_dir, phases_map, leagues))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
