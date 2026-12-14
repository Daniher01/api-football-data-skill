#!/usr/bin/env python3
"""CLI entrypoint for extracting historical player datasets from API-Football v3 + ClubElo."""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.aggregator import (
    BY_COMPETITION_COLUMNS,
    BY_SEASON_COLUMNS,
    aggregate_by_season,
    extract_competition_rows,
    get_primary_league_map,
    infer_current_season,
)
from scripts.client import (
    ApiFootballClient,
    ApiFootballError,
    CircuitBreakerOpenError,
    PlanRestrictionError,
    load_api_key,
)
from scripts.clubelo import ClubEloClient
from scripts.raw_store import DEFAULT_RAW_DIR, RawDataLakeStore, slugify
from scripts.transfermarkt import TransfermarktClient


DEFAULT_OUT_DIR = Path("data_lake") / "gold"


def parse_seasons_arg(raw: str | None) -> list[int] | None:
    if not raw:
        return None
    seasons: list[int] = []
    for part in raw.split(","):
        cleaned = part.strip()
        if not cleaned:
            continue
        if not cleaned.isdigit():
            raise ValueError(f"Invalid season value: {cleaned!r}. Expected 4-digit years like 2022,2023,2024.")
        seasons.append(int(cleaned))
    return sorted(set(seasons))


def write_csv(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({col: ("" if row.get(col) is None else row.get(col)) for col in columns})


def format_search_results(results: list[dict[str, Any]]) -> str:
    if not results:
        return "No matching players found."
    lines = [
        f"{'ID':>8} | {'Name':<28} | {'Age':>3} | {'Nationality':<18} | {'Birth Date':<10}",
        "-" * 78,
    ]
    for item in results:
        player = item.get("player") or item
        pid = player.get("id", "")
        name = (player.get("name") or "")[:28]
        age = player.get("age")
        age_str = str(age) if age is not None else "-"
        nat = (player.get("nationality") or "-")[:18]
        bdate = ((player.get("birth") or {}).get("date") or "-")[:10]
        lines.append(f"{str(pid):>8} | {name:<28} | {age_str:>3} | {nat:<18} | {bdate:<10}")
    return "\n".join(lines)


def _extract_primary_meta(
    resp: list[dict[str, Any]],
    season: int,
    fallback_player_name: str,
    include_international: bool = False,
) -> dict[str, Any]:
    """Identify primary (player_name, league_id, league_name, team_id, team_name) for lake partitioning."""
    player_name = fallback_player_name
    if resp:
        first_name = (resp[0].get("player") or {}).get("name")
        if first_name:
            player_name = str(first_name)

    rows = extract_competition_rows({season: resp}, include_international=include_international)
    if not rows and not include_international:
        rows = extract_competition_rows({season: resp}, include_international=True)

    if rows:
        primary = max(
            rows,
            key=lambda r: (r["minutes_participation"], r["appearances_participation"]),
        )
        return {
            "player_name": primary.get("player_name_identity") or player_name,
            "league_id": primary.get("league_id_identity"),
            "league_name": primary.get("league_name_identity") or "",
            "team_id": primary.get("team_id_identity"),
            "team_name": primary.get("team_name_identity") or "",
        }

    for entry in resp:
        for stat in entry.get("statistics") or []:
            team = stat.get("team") or {}
            league = stat.get("league") or {}
            if team.get("id") is not None and league.get("id") is not None:
                return {
                    "player_name": player_name,
                    "league_id": league.get("id"),
                    "league_name": league.get("name") or "",
                    "team_id": team.get("id"),
                    "team_name": team.get("name") or "",
                }

    return {
        "player_name": player_name,
        "league_id": None,
        "league_name": "",
        "team_id": None,
        "team_name": "",
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Extract historical player statistics from API-Football v3 enriched with ClubElo.",
    )
    parser.add_argument("--player", type=str, help="Player name to search or label the export.")
    parser.add_argument("--player-id", type=int, help="Exact API-Football player ID.")
    parser.add_argument(
        "--search-only",
        action="store_true",
        help="Search and print matching players without extracting season datasets.",
    )
    parser.add_argument(
        "--seasons",
        type=str,
        help="Comma-separated list of seasons (e.g. 2022,2023,2024). Overrides --last-n-seasons.",
    )
    parser.add_argument(
        "--last-n-seasons",
        type=int,
        default=6,
        help="Limit auto-discovered career seasons to the last N seasons window (default: 6). Ignored if --seasons or --all-seasons is passed.",
    )
    parser.add_argument(
        "--all-seasons",
        action="store_true",
        help="Fetch the player's entire available career instead of the default last-6-seasons window.",
    )
    parser.add_argument(
        "--raw-dir",
        type=str,
        default=str(DEFAULT_RAW_DIR),
        help=f"Bronze Raw Data Lake root directory (default: {DEFAULT_RAW_DIR.as_posix()}).",
    )
    parser.add_argument(
        "--out-dir",
        type=str,
        default=str(DEFAULT_OUT_DIR),
        help=f"Gold output base directory (default: {DEFAULT_OUT_DIR.as_posix()}).",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Read only from --raw-dir and local ClubElo cache; makes 0 API calls and requires no API_FOOTBALL_KEY.",
    )
    parser.add_argument("--skip-injuries", action="store_true", help="Skip /injuries enrichment.")
    parser.add_argument("--skip-team-context", action="store_true", help="Skip /teams/statistics enrichment.")
    parser.add_argument("--skip-elo", action="store_true", help="Skip ClubElo enrichment.")
    parser.add_argument("--skip-transfermarkt", action="store_true", help="Skip Transfermarkt enrichment.")
    parser.add_argument("--no-cache", action="store_true", help="Bypass local disk cache and raw lake reads.")
    parser.add_argument(
        "--no-wait",
        action="store_true",
        help="Do not sleep when per-minute rate limit is hit; open circuit breaker instead.",
    )
    parser.add_argument(
        "--include-international",
        action="store_true",
        help="Include national team competitions in addition to official club competitions.",
    )
    parser.add_argument(
        "--debug-artifacts",
        action="store_true",
        help="Also export <player-slug>_by_competition.csv and <player-slug>_sample_raw.json.",
    )
    return parser


def resolve_player_id(
    client: ApiFootballClient | None,
    raw_store: RawDataLakeStore,
    args: argparse.Namespace,
) -> tuple[int, str]:
    if args.player_id is not None:
        return args.player_id, args.player or f"player-{args.player_id}"

    if not args.player:
        raise ValueError("Provide either --player <name> or --player-id <id>.")

    if args.offline or client is None:
        cached_id = raw_store.find_player_id_by_name(args.player)
        if cached_id is None:
            raise LookupError(
                f"Player {args.player!r} not found in offline raw lake ({raw_store.raw_dir}). "
                "Pass --player-id <id> explicitly."
            )
        return cached_id, args.player

    results = client.search_players(args.player)
    if not results:
        raise LookupError(f"No players found matching {args.player!r}.")

    first = results[0].get("player") or results[0]
    pid = first.get("id")
    name = first.get("name") or args.player
    if pid is None:
        raise LookupError(f"Search result for {args.player!r} did not contain a valid player ID.")
    if len(results) > 1:
        print(
            f"[info] Multiple matches found for {args.player!r}; selecting top match: "
            f"{name} (ID {pid}). Use --search-only to inspect all candidates.",
            file=sys.stderr,
        )
    return int(pid), str(name)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if not args.player and args.player_id is None:
        parser.error("You must provide --player <name> or --player-id <id>.")

    if args.search_only and args.offline:
        print("Error: --search-only requires online API access and cannot be used with --offline.", file=sys.stderr)
        return 1

    try:
        requested_seasons = parse_seasons_arg(args.seasons)
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    raw_store = RawDataLakeStore(raw_dir=Path(args.raw_dir))
    use_raw_read = args.offline or (not args.no_cache)
    raw_lake_hits = 0

    client: ApiFootballClient | None = None
    if not args.offline:
        api_key = load_api_key()
        if not api_key:
            print(
                "Error: API_FOOTBALL_KEY is not set.\n"
                "Set it in your environment (e.g. export API_FOOTBALL_KEY=...) or in a local .env file, "
                "or pass --offline to regenerate from the local raw data lake.",
                file=sys.stderr,
            )
            return 1

        client = ApiFootballClient(
            api_key=api_key,
            use_cache=not args.no_cache,
            wait_on_minute_limit=not args.no_wait,
        )

    # Search-only workflow
    if args.search_only:
        if not args.player:
            print("Error: --search-only requires --player <name>.", file=sys.stderr)
            return 1
        assert client is not None
        try:
            results = client.search_players(args.player)
        except ApiFootballError as exc:
            print(f"Error searching players: {exc}", file=sys.stderr)
            return 1
        print(format_search_results(results))
        return 0

    # Resolve player ID
    try:
        player_id, player_label = resolve_player_id(client, raw_store, args)
    except (ValueError, LookupError, ApiFootballError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    # Determine seasons to process
    if requested_seasons is not None:
        seasons_to_fetch = requested_seasons
    elif args.offline:
        seasons_to_fetch = raw_store.list_cached_seasons(player_id)
        if not seasons_to_fetch:
            print(
                f"No cached seasons found in raw data lake ({raw_store.raw_dir}) for player ID {player_id}.",
                file=sys.stderr,
            )
            return 1
    else:
        assert client is not None
        try:
            seasons_to_fetch = client.get_player_seasons(player_id)
        except ApiFootballError as exc:
            print(f"Error fetching available seasons for player {player_id}: {exc}", file=sys.stderr)
            return 1
        if not seasons_to_fetch:
            print(f"No seasons found for player ID {player_id}.", file=sys.stderr)
            return 1
        if not args.all_seasons and args.last_n_seasons > 0:
            active_season = infer_current_season()
            min_season = active_season - (args.last_n_seasons - 1)
            seasons_to_fetch = [s for s in seasons_to_fetch if min_season <= s <= active_season]
            if not seasons_to_fetch:
                print(
                    f"No seasons for player ID {player_id} fall within the last {args.last_n_seasons} seasons "
                    f"({min_season}-{active_season}). Use --all-seasons to fetch older career seasons.",
                    file=sys.stderr,
                )
                return 1

    season_payloads: dict[int, list[dict[str, Any]]] = {}
    season_primary_meta: dict[int, dict[str, Any]] = {}
    skipped_plan_seasons: list[int] = []
    circuit_stopped = False

    # 1. Fetch player stats per season (Bronze lake read-first)
    for season in seasons_to_fetch:
        cached_stats = raw_store.find_player_stats(player_id, season) if use_raw_read else None
        if cached_stats is not None:
            raw_lake_hits += 1
            resp = cached_stats.get("response") or []
            if resp:
                season_payloads[season] = resp
                meta = _extract_primary_meta(resp, season, player_label, args.include_international)
                season_primary_meta[season] = meta
                if meta["player_name"]:
                    player_label = meta["player_name"]
            continue

        if args.offline:
            continue

        assert client is not None
        try:
            resp = client.get_player_stats(player_id, season)
            meta = _extract_primary_meta(resp, season, player_label, args.include_international)
            raw_store.save_player_stats(
                player_id=player_id,
                player_name=meta["player_name"],
                season=season,
                league_id=meta["league_id"],
                league_name=meta["league_name"],
                team_id=meta["team_id"],
                team_name=meta["team_name"],
                payload={
                    "endpoint": "/players",
                    "player_id": player_id,
                    "season": season,
                    "response": resp,
                },
            )
            if resp:
                season_payloads[season] = resp
                season_primary_meta[season] = meta
                if meta["player_name"]:
                    player_label = meta["player_name"]
        except PlanRestrictionError as exc:
            skipped_plan_seasons.append(season)
            print(f"[plan-skip] Season {season} skipped due to plan restriction: {exc}", file=sys.stderr)
        except CircuitBreakerOpenError as exc:
            circuit_stopped = True
            print(f"[circuit-breaker] Stopped during player stats at season {season}: {exc}", file=sys.stderr)
            break
        except ApiFootballError as exc:
            print(f"[warn] Failed to fetch season {season}: {exc}", file=sys.stderr)

    if not season_payloads:
        print(
            f"No player statistics could be loaded for player ID {player_id}. "
            f"(Plan-restricted seasons: {skipped_plan_seasons})",
            file=sys.stderr,
        )
        return 1

    comp_rows = extract_competition_rows(
        season_payloads,
        include_international=args.include_international,
    )

    # 2. Fetch injuries per fetched season (optional, Bronze lake read-first)
    injuries_by_season: dict[int, list[dict[str, Any]]] | None = None
    if not args.skip_injuries and not circuit_stopped:
        injuries_by_season = {}
        for season in sorted(season_payloads.keys()):
            cached_inj = raw_store.find_player_injuries(player_id, season) if use_raw_read else None
            if cached_inj is not None:
                raw_lake_hits += 1
                injuries_by_season[season] = cached_inj.get("response") or []
                continue

            if args.offline:
                continue

            assert client is not None
            try:
                inj_resp = client.get_player_injuries(player_id, season)
                injuries_by_season[season] = inj_resp
                meta = season_primary_meta.get(season) or _extract_primary_meta(
                    season_payloads[season], season, player_label, args.include_international
                )
                raw_store.save_player_injuries(
                    player_id=player_id,
                    player_name=meta["player_name"],
                    season=season,
                    league_id=meta["league_id"],
                    league_name=meta["league_name"],
                    team_id=meta["team_id"],
                    team_name=meta["team_name"],
                    payload={
                        "endpoint": "/injuries",
                        "player_id": player_id,
                        "season": season,
                        "response": inj_resp,
                    },
                )
            except PlanRestrictionError as exc:
                print(f"[plan-skip] Injuries for season {season} skipped: {exc}", file=sys.stderr)
            except CircuitBreakerOpenError as exc:
                circuit_stopped = True
                print(f"[circuit-breaker] Stopped during injuries at season {season}: {exc}", file=sys.stderr)
                break
            except ApiFootballError as exc:
                print(f"[warn] Failed to fetch injuries for season {season}: {exc}", file=sys.stderr)

    # 3. Fetch team statistics for each (season, team_id) primary league (optional, Bronze lake read-first)
    team_stats_by_key: dict[tuple[int, int], dict[str, Any]] | None = None
    primary_league_map = get_primary_league_map(comp_rows)
    team_name_map = {
        (row["season_identity"], row["team_id_identity"]): row["team_name_identity"]
        for row in comp_rows
    }
    if not args.skip_team_context and not circuit_stopped:
        team_stats_by_key = {}
        for (season, team_id), (league_id, league_name) in sorted(primary_league_map.items()):
            if league_id is None:
                continue

            cached_team = (
                raw_store.find_team_statistics(season=season, league_id=league_id, team_id=team_id)
                if use_raw_read
                else None
            )
            if cached_team is not None:
                raw_lake_hits += 1
                resp_obj = cached_team.get("response") if "response" in cached_team else cached_team
                if isinstance(resp_obj, dict):
                    team_stats_by_key[(season, team_id)] = resp_obj
                continue

            if args.offline:
                continue

            assert client is not None
            try:
                team_stats = client.get_team_statistics(
                    team_id=team_id,
                    league_id=league_id,
                    season=season,
                )
                team_stats_by_key[(season, team_id)] = team_stats
                raw_store.save_team_statistics(
                    season=season,
                    league_id=league_id,
                    league_name=league_name,
                    team_id=team_id,
                    team_name=team_name_map.get((season, team_id), f"team-{team_id}"),
                    payload={
                        "endpoint": "/teams/statistics",
                        "season": season,
                        "league_id": league_id,
                        "team_id": team_id,
                        "response": team_stats,
                    },
                )
            except PlanRestrictionError as exc:
                print(
                    f"[plan-skip] Team stats for team={team_id} league={league_id} season={season} skipped: {exc}",
                    file=sys.stderr,
                )
            except CircuitBreakerOpenError as exc:
                circuit_stopped = True
                print(
                    f"[circuit-breaker] Stopped during team stats at season {season}, team {team_id}: {exc}",
                    file=sys.stderr,
                )
                break
            except ApiFootballError as exc:
                print(
                    f"[warn] Failed to fetch team stats for team={team_id} league={league_id} season={season}: {exc}",
                    file=sys.stderr,
                )

    # 4. ClubElo enrichment (optional, does not consume API-Football quota)
    elo_by_key: dict[tuple[int, int], dict[str, float | None]] = {}
    if not args.skip_elo:
        elo_client = ClubEloClient(use_cache=args.offline or (not args.no_cache), offline=args.offline)
        seen_pairs: set[tuple[int, int]] = set()
        for row in comp_rows:
            pair = (row["season_identity"], row["team_id_identity"])
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)
            elo_by_key[pair] = elo_client.lookup_team_elo(row["team_name_identity"], row["season_identity"])

    # 4b. Transfermarkt enrichment (optional, local Bronze dataset, does not consume API-Football quota)
    market_by_record: dict[tuple[int, int, int], dict[str, Any]] = {}
    if not args.skip_transfermarkt:
        tm_client = TransfermarktClient(
            raw_dir=raw_store.raw_dir,
            allow_download=not args.offline,
            offline=args.offline,
        )
        for row in comp_rows:
            pid_val = row.get("player_id_identity")
            tid_val = row.get("team_id_identity")
            season_val = row.get("season_identity")
            if pid_val is None or tid_val is None or season_val is None:
                continue
            record_key = (int(pid_val), int(tid_val), int(season_val))
            if record_key in market_by_record:
                continue
            market_by_record[record_key] = tm_client.lookup_player_season(
                player_name=row["player_name_identity"],
                birth_date=row["birth_date_identity"],
                team_name=row["team_name_identity"],
                season=int(season_val),
            )

    # 5. Aggregate & export Gold CSV
    season_rows = aggregate_by_season(
        comp_rows=comp_rows,
        injuries_by_season=injuries_by_season,
        team_stats_by_key=team_stats_by_key,
        elo_by_key=elo_by_key,
        market_by_record=market_by_record or None,
    )

    player_slug = slugify(player_label, fallback="player")
    out_folder = Path(args.out_dir)
    out_folder.mkdir(parents=True, exist_ok=True)

    by_season_path = out_folder / f"{player_slug}_by_season.csv"
    write_csv(by_season_path, BY_SEASON_COLUMNS, season_rows)

    print(f"Exported player dataset for {player_label} (ID {player_id}):")
    print(f"  - Raw lake dir: {raw_store.raw_dir}")
    print(f"  - By season ({len(season_rows)} rows): {by_season_path}")

    if args.debug_artifacts:
        by_comp_path = out_folder / f"{player_slug}_by_competition.csv"
        sample_raw_path = out_folder / f"{player_slug}_sample_raw.json"
        write_csv(by_comp_path, BY_COMPETITION_COLUMNS, comp_rows)

        latest_season = max(season_payloads.keys())
        sample_payload = {
            "player_id": player_id,
            "player_name": player_label,
            "sample_season": latest_season,
            "player_stats": season_payloads[latest_season],
            "injuries": (injuries_by_season or {}).get(latest_season),
            "team_statistics": {
                f"{s}_{tid}": data
                for (s, tid), data in (team_stats_by_key or {}).items()
                if s == latest_season
            },
        }
        sample_raw_path.write_text(json.dumps(sample_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"  - By competition ({len(comp_rows)} rows): {by_comp_path}")
        print(f"  - Raw sample JSON: {sample_raw_path}")

    requests_made = client.state.requests_made if client is not None else 0
    remaining_day = client.state.remaining_day if client is not None else "offline"
    print(
        f"  - API requests made: {requests_made} | "
        f"Raw lake hits: {raw_lake_hits} | "
        f"Remaining day: {remaining_day}"
    )
    if skipped_plan_seasons:
        print(f"  - Skipped (plan restriction): {skipped_plan_seasons}")
    if circuit_stopped:
        print("  - Notice: Stopped early due to circuit breaker; partial fetched data was saved safely.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
