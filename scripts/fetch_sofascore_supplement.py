#!/usr/bin/env python3
"""Complementary Sofascore paginated league harvester for sparse API-Football seasons.

Fetches season-level player statistics via Sofascore's paginated tournament endpoint
(`/unique-tournament/{tid}/season/{sid}/statistics?limit=100&filters=position.in.{G,D,M,F}`)
for leagues where API-Football returned empty/sparse player coverage.

Safeguards:
  - Strict Circuit Breaker: aborts immediately with exit code 42 on HTTP 403/429.
  - Conservative delay between requests (default 1.0s).
  - Resumable: skips leagues that already have `statistics.json` unless `--force`.

Requires `curl_cffi`:
  uv run --isolated --no-project --with curl_cffi python3 scripts/fetch_sofascore_supplement.py \
    --raw-dir /path/to/football-data-lake/raw
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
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

STAT_FIELDS = ",".join(
    [
        "goals",
        "assists",
        "minutesPlayed",
        "appearances",
        "matchesStarted",
        "rating",
        "keyPasses",
        "accuratePasses",
        "totalPasses",
        "successfulDribbles",
        "successfulDribblesPercentage",
        "tackles",
        "interceptions",
        "blockedShots",
        "totalDuelsWon",
        "totalDuelsWonPercentage",
        "yellowCards",
        "redCards",
        "saves",
        "goalsConceded",
        "fouls",
        "wasFouled",
        "totalShots",
        "shotsOnTarget",
        "penaltiesTaken",
        "penaltyGoals",
        "penaltyWon",
        "penaltyConceded",
        "penaltySave",
    ]
)

POSITION_CODES = ("G", "D", "M", "F")


@dataclass(frozen=True)
class SofascoreSubTournament:
    tournament_id: int
    season_id: int
    label: str


@dataclass(frozen=True)
class ComplementaryLeagueTarget:
    af_league_id: int
    af_league_name: str
    slug: str
    country: str
    season: int
    sub_tournaments: tuple[SofascoreSubTournament, ...]


# Sparse 2026 API-Football leagues (< 50 player rows in 2026 vs complete 2025)
DEFAULT_TARGETS_2026: tuple[ComplementaryLeagueTarget, ...] = (
    ComplementaryLeagueTarget(
        af_league_id=268,
        af_league_name="Primera División",
        slug="primera-division",
        country="Uruguay",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(278, 89288, "Primera Division 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=299,
        af_league_name="Primera División",
        slug="primera-division",
        country="Venezuela",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(231, 88538, "Primera Division 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=129,
        af_league_name="Primera Nacional",
        slug="primera-nacional",
        country="Argentina",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(703, 87940, "Primera Nacional 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=250,
        af_league_name="Division Profesional - Apertura",
        slug="division-profesional-apertura",
        country="Paraguay",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(11540, 87238, "Division de Honor, Apertura 2026"),
            SofascoreSubTournament(11541, 87613, "Division de Honor, Clausura 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=304,
        af_league_name="Liga Panameña de Fútbol",
        slug="liga-panamena-de-futbol",
        country="Panama",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(11534, 98011, "Liga Panamena 26/27"),
            SofascoreSubTournament(11533, 88487, "Liga Panamena, Clausura 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=339,
        af_league_name="Liga Nacional",
        slug="liga-nacional",
        country="Guatemala",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(11619, 97298, "Liga Nacional 2026"),
            SofascoreSubTournament(11615, 88355, "Liga Bantrab, Clausura 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=435,
        af_league_name="Primera Federación",
        slug="primera-federacion",
        country="Spain",
        season=2025,
        sub_tournaments=(
            SofascoreSubTournament(17073, 77727, "Primera Federacion 25/26"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=435,
        af_league_name="Primera Federación",
        slug="primera-federacion",
        country="Spain",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(17073, 97382, "Primera Federacion 26/27"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=75,
        af_league_name="Serie C",
        slug="serie-c",
        country="Brazil",
        season=2025,
        sub_tournaments=(
            SofascoreSubTournament(1281, 72841, "Brasileiro Serie C 2025"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=75,
        af_league_name="Serie C",
        slug="serie-c",
        country="Brazil",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(1281, 90642, "Brasileiro Serie C 2026"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=629,
        af_league_name="Brasileirão Sub-20",
        slug="brasileirao-sub-20",
        country="Brazil",
        season=2025,
        sub_tournaments=(
            SofascoreSubTournament(9233, 72827, "U20 Brasileiro Serie A 2025"),
        ),
    ),
    ComplementaryLeagueTarget(
        af_league_id=629,
        af_league_name="Brasileirão Sub-20",
        slug="brasileirao-sub-20",
        country="Brazil",
        season=2026,
        sub_tournaments=(
            SofascoreSubTournament(9233, 89720, "U20 Brasileiro Serie A 2026"),
        ),
    ),
)


class CircuitOpenError(RuntimeError):
    """Raised immediately on HTTP 403/429."""

    def __init__(self, status_code: int, url: str) -> None:
        self.status_code = status_code
        super().__init__(f"Circuit OPEN (HTTP {status_code}) on {url}")


def _get_json(url: str, delay: float) -> dict[str, Any] | None:
    resp = requests.get(url, headers=HEADERS, impersonate="chrome", timeout=25)
    if resp.status_code in (403, 429):
        raise CircuitOpenError(resp.status_code, url)
    time.sleep(delay)
    if resp.status_code == 404:
        return None
    if resp.status_code != 200:
        raise RuntimeError(f"Unexpected HTTP {resp.status_code} for {url}")
    return resp.json()


def harvest_target(
    target: ComplementaryLeagueTarget,
    raw_dir: Path,
    *,
    delay: float = 1.0,
    force: bool = False,
) -> tuple[int, int]:
    """Harvest one complementary league target. Returns (records_count, requests_made)."""
    out_dir = (
        raw_dir
        / "_sofascore"
        / f"season={target.season}"
        / f"league={target.af_league_id}_{target.slug}"
    )
    out_file = out_dir / "statistics.json"
    if out_file.is_file() and not force:
        existing = json.loads(out_file.read_text(encoding="utf-8"))
        rec_count = len(existing.get("records", []))
        print(
            f"[skip] AF={target.af_league_id} ({target.country} - {target.af_league_name}) "
            f"already exists ({rec_count} records)"
        )
        return rec_count, 0

    records: list[dict[str, Any]] = []
    requests_made = 0

    for sub in target.sub_tournaments:
        for pos_code in POSITION_CODES:
            offset = 0
            limit = 100
            while True:
                url = (
                    f"https://www.sofascore.com/api/v1/unique-tournament/{sub.tournament_id}"
                    f"/season/{sub.season_id}/statistics"
                    f"?limit={limit}&offset={offset}&accumulation=total"
                    f"&order=-minutesPlayed&filters=position.in.{pos_code}&fields={STAT_FIELDS}"
                )
                payload = _get_json(url, delay)
                requests_made += 1
                if not payload:
                    break
                results = payload.get("results") or []
                if not results:
                    break
                for row in results:
                    records.append(
                        {
                            "position_code": pos_code,
                            "sub_tournament_id": sub.tournament_id,
                            "sub_season_id": sub.season_id,
                            "sub_label": sub.label,
                            "data": row,
                        }
                    )
                pages = int(payload.get("pages") or 1)
                current_page = (offset // limit) + 1
                if current_page >= pages or len(results) < limit:
                    break
                offset += limit

    out_dir.mkdir(parents=True, exist_ok=True)
    bundle = {
        "source": "sofascore",
        "af_league_id": target.af_league_id,
        "af_league_name": target.af_league_name,
        "country": target.country,
        "season": target.season,
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "requests_made": requests_made,
        "records_count": len(records),
        "records": records,
    }
    tmp_path = out_file.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(bundle, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(out_file)

    print(
        f"[ok] AF={target.af_league_id} ({target.country} - {target.af_league_name}): "
        f"{len(records)} raw records in {requests_made} requests -> {out_file}"
    )
    return len(records), requests_made


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Harvest complementary Sofascore player stats for sparse 2026 API-Football leagues."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        required=True,
        help="Path to football-data-lake/raw directory.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.0,
        help="Delay in seconds between Sofascore requests (default: 1.0).",
    )
    parser.add_argument(
        "--league-id",
        type=int,
        action="append",
        help="Optional API-Football league_id filter (repeatable).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-fetch even if statistics.json already exists.",
    )
    args = parser.parse_args(argv)

    targets = DEFAULT_TARGETS_2026
    if args.league_id:
        allowed = set(args.league_id)
        targets = tuple(t for t in targets if t.af_league_id in allowed)

    total_records = 0
    total_requests = 0
    try:
        for target in targets:
            recs, reqs = harvest_target(
                target,
                args.raw_dir,
                delay=max(0.5, args.delay),
                force=args.force,
            )
            total_records += recs
            total_requests += reqs
    except CircuitOpenError as exc:
        print(f"[RATE_LIMITED] {exc}", file=sys.stderr)
        return RATE_LIMIT_EXIT_CODE

    print(
        f"Done: {len(targets)} leagues processed | {total_records} raw records | "
        f"{total_requests} HTTP requests."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
