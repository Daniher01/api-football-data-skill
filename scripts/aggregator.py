"""Aggregation and feature engineering for API-Football v3 player statistics."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any


# Exact column schema matching docs/SILVER.md (102 columns)
BY_SEASON_COLUMNS: list[str] = [
    # 1. Identity (_identity)
    "record_id_identity",
    "record_label_identity",
    "player_id_identity",
    "player_name_identity",
    "birth_date_identity",
    "age_identity",
    "nationality_identity",
    "position_identity",
    "sub_position_identity",
    "preferred_foot_identity",
    "season_identity",
    "is_current_season_identity",
    "last_season_seen_identity",
    "team_id_identity",
    "team_name_identity",
    "primary_league_identity",
    "primary_league_id_identity",
    "primary_league_country_identity",
    "competitions_count_identity",
    # 2. Participation (_participation)
    "appearances_participation",
    "lineups_participation",
    "lineup_rate_pct_participation",
    "minutes_participation",
    "minutes_per_app_participation",
    "sub_in_participation",
    "sub_out_participation",
    "bench_participation",
    "captain_apps_participation",
    "rating_weighted_participation",
    # 3. Offensive (_offensive)
    "goals_offensive",
    "goals_p90_offensive",
    "assists_offensive",
    "assists_p90_offensive",
    "goal_contributions_offensive",
    "ga_p90_offensive",
    "shots_total_offensive",
    "shots_total_p90_offensive",
    "shots_on_offensive",
    "shots_on_p90_offensive",
    "shot_accuracy_pct_offensive",
    "goals_per_shot_offensive",
    "passes_total_offensive",
    "passes_total_p90_offensive",
    "passes_key_offensive",
    "passes_key_p90_offensive",
    "dribbles_attempts_offensive",
    "dribbles_attempts_p90_offensive",
    "dribbles_success_offensive",
    "dribbles_success_p90_offensive",
    "dribble_success_pct_offensive",
    "fouls_drawn_offensive",
    "fouls_drawn_p90_offensive",
    "penalties_won_offensive",
    "penalties_scored_offensive",
    "penalties_missed_offensive",
    # 4. Defensive & Discipline (_defensive)
    "tackles_total_defensive",
    "tackles_total_p90_defensive",
    "blocks_defensive",
    "blocks_p90_defensive",
    "interceptions_defensive",
    "interceptions_p90_defensive",
    "defensive_actions_defensive",
    "defensive_actions_p90_defensive",
    "duels_total_defensive",
    "duels_total_p90_defensive",
    "duels_won_defensive",
    "duels_won_p90_defensive",
    "duels_won_pct_defensive",
    "dribbled_past_defensive",
    "dribbled_past_p90_defensive",
    "fouls_committed_defensive",
    "fouls_committed_p90_defensive",
    "penalties_committed_defensive",
    "yellow_cards_defensive",
    "yellow_cards_p90_defensive",
    "yellowred_cards_defensive",
    "red_cards_defensive",
    "goals_conceded_defensive",
    "goals_conceded_p90_defensive",
    "saves_defensive",
    "saves_p90_defensive",
    "penalties_saved_defensive",
    # 5. Availability & Injuries (_availability)
    "injury_fixtures_missed_availability",
    "injury_episodes_availability",
    "injury_reasons_availability",
    "suspension_fixtures_missed_availability",
    "availability_rate_pct_availability",
    # 6. Club Context (_club_context) & Club Share (_club_share)
    "primary_formation_club_context",
    "matches_club_context",
    "win_rate_pct_club_context",
    "goals_for_pg_club_context",
    "goals_against_pg_club_context",
    "clean_sheet_pct_club_context",
    "minutes_share_pct_club_share",
    "goal_share_pct_club_share",
    "ga_share_pct_club_share",
    "card_share_pct_club_share",
    # 7. Competitive Elo Context (_elo)
    "team_elo_elo",
    "league_avg_elo_elo",
    "team_vs_league_elo_diff_elo",
    # 8. Market Value & Contract (_market)
    "market_value_eur_market",
    "contract_expiration_date_market",
]

BY_COMPETITION_COLUMNS: list[str] = [
    "player_id_identity",
    "player_name_identity",
    "birth_date_identity",
    "age_identity",
    "nationality_identity",
    "position_identity",
    "season_identity",
    "team_id_identity",
    "team_name_identity",
    "league_id_identity",
    "league_name_identity",
    "league_country_identity",
    "appearances_participation",
    "lineups_participation",
    "minutes_participation",
    "sub_in_participation",
    "sub_out_participation",
    "bench_participation",
    "captain_apps_participation",
    "rating_participation",
    "goals_offensive",
    "assists_offensive",
    "shots_total_offensive",
    "shots_on_offensive",
    "passes_total_offensive",
    "passes_key_offensive",
    "dribbles_attempts_offensive",
    "dribbles_success_offensive",
    "fouls_drawn_offensive",
    "penalties_won_offensive",
    "penalties_scored_offensive",
    "penalties_missed_offensive",
    "tackles_total_defensive",
    "blocks_defensive",
    "interceptions_defensive",
    "duels_total_defensive",
    "duels_won_defensive",
    "dribbled_past_defensive",
    "fouls_committed_defensive",
    "penalties_committed_defensive",
    "yellow_cards_defensive",
    "yellowred_cards_defensive",
    "red_cards_defensive",
    "goals_conceded_defensive",
    "saves_defensive",
    "penalties_saved_defensive",
]

_CLUB_COMPETITION_WHITELIST = (
    "club world cup",
    "champions league",
    "europa league",
    "conference league",
    "libertadores",
    "sudamericana",
    "recopa",
    "super cup",
    "intercontinental",
    "leagues cup",
    "concacaf champions",
    "afc champions",
    "caf champions",
)

_FRIENDLY_KEYWORDS = (
    "friendly",
    "friendlies",
)

_INTERNATIONAL_KEYWORDS = (
    "world cup",
    "euro championship",
    "uefa nations league",
    "nations league",
    "copa america",
    "olympics",
    "olympic",
    "south american",
    "concacaf",
    "africa cup",
    "african nations",
    "asian cup",
    "arab cup",
    "confederations cup",
    "gold cup",
    "qualification",
    "qualifiers",
    "international",
)

_SUSPENSION_KEYWORDS = (
    "suspended",
    "suspension",
    "red card",
    "yellow card",
    "yellow cards",
    "inactive",
    "disciplinary",
    "ban",
    "banned",
    "coach's decision",
    "coach decision",
)


def _to_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return int(value)
    try:
        return int(float(value))
    except (ValueError, TypeError):
        return default


def _to_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def _p90(value: int | float, minutes: int) -> float | None:
    if minutes <= 0:
        return None
    return round((value / minutes) * 90.0, 3)


_POSITION_MAP: dict[str, str] = {
    "attacker": "Attacker",
    "forward": "Attacker",
    "striker": "Attacker",
    "winger": "Attacker",
    "midfielder": "Midfielder",
    "defender": "Defender",
    "goalkeeper": "Goalkeeper",
}


def normalize_position(raw: str | None) -> str | None:
    """Normalize raw API-Football position strings to the 4 canonical positions or None."""
    if not raw or not isinstance(raw, str):
        return None
    return _POSITION_MAP.get(raw.strip().lower())


def _pct(numerator: int | float, denominator: int | float, decimals: int = 2) -> float | None:
    if denominator <= 0:
        return None
    return round((numerator / denominator) * 100.0, decimals)


def _capped_pct(
    numerator: int | float,
    denominator: int | float,
    decimals: int = 2,
    cap: float = 100.0,
) -> float | None:
    pct = _pct(numerator, denominator, decimals=decimals)
    if pct is None:
        return None
    return min(pct, cap)


def _ratio(numerator: int | float, denominator: int | float, decimals: int = 3) -> float | None:
    if denominator <= 0:
        return None
    return round(numerator / denominator, decimals)


def is_included_competition(
    league_name: str | None,
    include_international: bool = False,
) -> bool:
    """Return True if the competition should be kept in the dataset."""
    if not league_name:
        return False
    lower = league_name.strip().lower()

    # Always exclude friendlies (unofficial)
    if any(kw in lower for kw in _FRIENDLY_KEYWORDS):
        return False

    if include_international:
        return True

    # Explicitly preserve international club competitions (e.g., Champions League, Club World Cup)
    if any(kw in lower for kw in _CLUB_COMPETITION_WHITELIST):
        return True

    if any(kw in lower for kw in _INTERNATIONAL_KEYWORDS):
        return False

    return True


def _compute_age(birth_date: str | None, season: int, fallback_age: int | None = None) -> int | None:
    if birth_date and len(birth_date) >= 4 and birth_date[:4].isdigit():
        return season - int(birth_date[:4])
    return fallback_age


def extract_competition_rows(
    season_payloads: dict[int, list[dict[str, Any]]],
    include_international: bool = False,
) -> list[dict[str, Any]]:
    """Flatten API-Football /players season payloads into atomic competition-level rows."""
    rows: list[dict[str, Any]] = []

    for season in sorted(season_payloads.keys()):
        entries = season_payloads.get(season) or []
        for entry in entries:
            player = entry.get("player") or {}
            stats_list = entry.get("statistics") or []

            player_id = player.get("id")
            player_name = player.get("name") or ""
            birth = player.get("birth") or {}
            birth_date = birth.get("date")
            nationality = player.get("nationality") or ""
            fallback_age = _to_int(player.get("age"), default=0) or None

            for stat in stats_list:
                team = stat.get("team") or {}
                league = stat.get("league") or {}
                games = stat.get("games") or {}
                subs = stat.get("substitutes") or {}
                shots = stat.get("shots") or {}
                goals = stat.get("goals") or {}
                passes = stat.get("passes") or {}
                tackles = stat.get("tackles") or {}
                duels = stat.get("duels") or {}
                dribbles = stat.get("dribbles") or {}
                fouls = stat.get("fouls") or {}
                cards = stat.get("cards") or {}
                penalty = stat.get("penalty") or {}

                league_name = league.get("name") or ""
                if not is_included_competition(league_name, include_international=include_international):
                    continue

                team_id = team.get("id")
                if team_id is None:
                    continue

                stat_season = _to_int(league.get("season"), default=season)
                appearances = _to_int(games.get("appearences", games.get("appearances")))
                minutes = _to_int(games.get("minutes"))
                bench = _to_int(subs.get("bench"))

                # Skip completely empty competition stubs with zero participation
                if appearances == 0 and minutes == 0 and bench == 0:
                    continue

                penalties_committed = _to_int(
                    penalty.get("commited") if penalty.get("commited") is not None else penalty.get("committed")
                )

                rows.append(
                    {
                        "player_id_identity": player_id,
                        "player_name_identity": player_name,
                        "birth_date_identity": birth_date,
                        "age_identity": _compute_age(birth_date, stat_season, fallback_age),
                        "nationality_identity": nationality,
                        "position_identity": normalize_position(games.get("position")),
                        "season_identity": stat_season,
                        "team_id_identity": team_id,
                        "team_name_identity": team.get("name") or "",
                        "league_id_identity": league.get("id"),
                        "league_name_identity": league_name,
                        "league_country_identity": league.get("country") or "",
                        "appearances_participation": appearances,
                        "lineups_participation": _to_int(games.get("lineups")),
                        "minutes_participation": minutes,
                        "sub_in_participation": _to_int(subs.get("in")),
                        "sub_out_participation": _to_int(subs.get("out")),
                        "bench_participation": bench,
                        "captain_apps_participation": _to_int(games.get("captain")),
                        "rating_participation": _to_float(games.get("rating")),
                        "goals_offensive": _to_int(goals.get("total")),
                        "assists_offensive": _to_int(goals.get("assists")),
                        "shots_total_offensive": _to_int(shots.get("total")),
                        "shots_on_offensive": _to_int(shots.get("on")),
                        "passes_total_offensive": _to_int(passes.get("total")),
                        "passes_key_offensive": _to_int(passes.get("key")),
                        "dribbles_attempts_offensive": _to_int(dribbles.get("attempts")),
                        "dribbles_success_offensive": _to_int(dribbles.get("success")),
                        "fouls_drawn_offensive": _to_int(fouls.get("drawn")),
                        "penalties_won_offensive": _to_int(penalty.get("won")),
                        "penalties_scored_offensive": _to_int(penalty.get("scored")),
                        "penalties_missed_offensive": _to_int(penalty.get("missed")),
                        "tackles_total_defensive": _to_int(tackles.get("total")),
                        "blocks_defensive": _to_int(tackles.get("blocks")),
                        "interceptions_defensive": _to_int(tackles.get("interceptions")),
                        "duels_total_defensive": _to_int(duels.get("total")),
                        "duels_won_defensive": _to_int(duels.get("won")),
                        "dribbled_past_defensive": _to_int(dribbles.get("past")),
                        "fouls_committed_defensive": _to_int(fouls.get("committed")),
                        "penalties_committed_defensive": penalties_committed,
                        "yellow_cards_defensive": _to_int(cards.get("yellow")),
                        "yellowred_cards_defensive": _to_int(cards.get("yellowred")),
                        "red_cards_defensive": _to_int(cards.get("red")),
                        "goals_conceded_defensive": _to_int(goals.get("conceded")),
                        "saves_defensive": _to_int(goals.get("saves")),
                        "penalties_saved_defensive": _to_int(penalty.get("saved")),
                    }
                )

    return rows


def get_primary_league_map(comp_rows: list[dict[str, Any]]) -> dict[tuple[int, int], tuple[int | None, str]]:
    """Map (season, team_id) -> (primary_league_id, primary_league_name) by highest minutes played."""
    grouped: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    for row in comp_rows:
        grouped[(row["season_identity"], row["team_id_identity"])].append(row)

    result: dict[tuple[int, int], tuple[int | None, str]] = {}
    for key, items in grouped.items():
        primary = max(
            items,
            key=lambda r: (r["minutes_participation"], r["appearances_participation"]),
        )
        result[key] = (primary.get("league_id_identity"), primary.get("league_name_identity") or "")
    return result


def _parse_iso_date(raw: str | None) -> date | None:
    if not raw:
        return None
    text = raw.strip()
    if len(text) >= 10:
        try:
            return datetime.strptime(text[:10], "%Y-%m-%d").date()
        except ValueError:
            return None
    return None


def _is_suspension_record(reason: str, record_type: str) -> bool:
    combined = f"{reason} {record_type}".lower()
    return any(kw in combined for kw in _SUSPENSION_KEYWORDS)


def aggregate_injuries(
    injuries_raw: list[dict[str, Any]] | None,
    appearances: int,
    team_id: int | None = None,
    episode_gap_days: int = 14,
) -> dict[str, Any]:
    """Aggregate /injuries records into _availability columns, separating injuries from suspensions."""
    if injuries_raw is None:
        return {
            "injury_fixtures_missed_availability": None,
            "injury_episodes_availability": None,
            "injury_reasons_availability": None,
            "suspension_fixtures_missed_availability": None,
            "availability_rate_pct_availability": None,
        }

    seen_fixtures: set[Any] = set()
    injury_missed = 0
    suspension_missed = 0
    injury_dates: list[date] = []
    reasons: list[str] = []
    reasons_seen: set[str] = set()

    for rec in injuries_raw:
        rec_team_id = (rec.get("team") or {}).get("id")
        if team_id is not None and rec_team_id is not None and rec_team_id != team_id:
            continue

        fixture = rec.get("fixture") or {}
        fixture_id = fixture.get("id")
        if fixture_id is not None:
            if fixture_id in seen_fixtures:
                continue
            seen_fixtures.add(fixture_id)

        player_info = rec.get("player") or {}
        reason = (player_info.get("reason") or "").strip()
        rec_type = (player_info.get("type") or "").strip()

        if _is_suspension_record(reason, rec_type):
            suspension_missed += 1
        else:
            injury_missed += 1
            parsed_date = _parse_iso_date(fixture.get("date"))
            if parsed_date is not None:
                injury_dates.append(parsed_date)
            if reason and reason not in reasons_seen:
                reasons_seen.add(reason)
                reasons.append(reason)

    if injury_missed == 0:
        episodes = 0
    elif not injury_dates:
        episodes = 1
    else:
        unique_dates = sorted(set(injury_dates))
        episodes = 1
        for prev, curr in zip(unique_dates, unique_dates[1:]):
            if (curr - prev).days > episode_gap_days:
                episodes += 1

    total_missed = injury_missed + suspension_missed
    availability_rate = _pct(appearances, appearances + total_missed) if (appearances + total_missed) > 0 else None

    return {
        "injury_fixtures_missed_availability": injury_missed,
        "injury_episodes_availability": episodes,
        "injury_reasons_availability": "; ".join(reasons) if reasons else "",
        "suspension_fixtures_missed_availability": suspension_missed,
        "availability_rate_pct_availability": availability_rate,
    }


def _sum_team_cards(cards_obj: dict[str, Any] | None) -> int:
    if not isinstance(cards_obj, dict):
        return 0
    total = 0
    for color in ("yellow", "red"):
        buckets = cards_obj.get(color)
        if not isinstance(buckets, dict):
            continue
        for bucket in buckets.values():
            if isinstance(bucket, dict):
                total += _to_int(bucket.get("total"))
    return total


def extract_team_context_and_share(
    team_stats: dict[str, Any] | None,
    primary_league_row: dict[str, Any],
) -> dict[str, Any]:
    """Compute _club_context and _club_share columns from /teams/statistics."""
    empty = {
        "primary_formation_club_context": None,
        "matches_club_context": None,
        "win_rate_pct_club_context": None,
        "goals_for_pg_club_context": None,
        "goals_against_pg_club_context": None,
        "clean_sheet_pct_club_context": None,
        "minutes_share_pct_club_share": None,
        "goal_share_pct_club_share": None,
        "ga_share_pct_club_share": None,
        "card_share_pct_club_share": None,
    }
    if not team_stats:
        return empty

    lineups = team_stats.get("lineups") or []
    primary_formation: str | None = None
    if isinstance(lineups, list) and lineups:
        best = max(lineups, key=lambda item: _to_int(item.get("played")))
        primary_formation = best.get("formation") or None

    fixtures = team_stats.get("fixtures") or {}
    played = _to_int((fixtures.get("played") or {}).get("total"))
    wins = _to_int((fixtures.get("wins") or {}).get("total"))

    goals = team_stats.get("goals") or {}
    gf = _to_int(((goals.get("for") or {}).get("total") or {}).get("total"))
    ga = _to_int(((goals.get("against") or {}).get("total") or {}).get("total"))

    clean_sheets = _to_int((team_stats.get("clean_sheet") or {}).get("total"))
    team_cards = _sum_team_cards(team_stats.get("cards"))

    # Scope player numerator to the same primary league as /teams/statistics
    player_minutes = primary_league_row["minutes_participation"]
    player_goals = primary_league_row["goals_offensive"]
    player_assists = primary_league_row["assists_offensive"]
    player_cards = (
        primary_league_row["yellow_cards_defensive"]
        + primary_league_row["yellowred_cards_defensive"]
        + primary_league_row["red_cards_defensive"]
    )

    return {
        "primary_formation_club_context": primary_formation,
        "matches_club_context": played if played > 0 else None,
        "win_rate_pct_club_context": _pct(wins, played),
        "goals_for_pg_club_context": round(gf / played, 2) if played > 0 else None,
        "goals_against_pg_club_context": round(ga / played, 2) if played > 0 else None,
        "clean_sheet_pct_club_context": _pct(clean_sheets, played),
        "minutes_share_pct_club_share": _capped_pct(player_minutes, played * 90),
        "goal_share_pct_club_share": _capped_pct(player_goals, gf),
        "ga_share_pct_club_share": _capped_pct(player_goals + player_assists, gf),
        "card_share_pct_club_share": _capped_pct(player_cards, team_cards),
    }


def infer_current_season(reference_date: date | None = None) -> int:
    """Infer the active season start year (European calendar: July-June)."""
    today = reference_date or date.today()
    return today.year if today.month >= 7 else today.year - 1


def aggregate_by_season(
    comp_rows: list[dict[str, Any]],
    injuries_by_season: dict[int, list[dict[str, Any]]] | None = None,
    team_stats_by_key: dict[tuple[int, int], dict[str, Any]] | None = None,
    elo_by_key: dict[tuple[int, int], dict[str, float | None]] | None = None,
    current_season: int | None = None,
    last_season_by_player: dict[int, int] | None = None,
    market_by_record: dict[tuple[int, int, int], dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Aggregate competition-level rows into the primary player-season-club dataset."""
    active_season = current_season if current_season is not None else infer_current_season()

    if last_season_by_player is None:
        computed_last_season: dict[int, int] = {}
        for row in comp_rows:
            pid = row.get("player_id_identity")
            if pid is None:
                continue
            season_val = row["season_identity"]
            prev = computed_last_season.get(pid)
            if prev is None or season_val > prev:
                computed_last_season[pid] = season_val
        last_season_map = computed_last_season
    else:
        last_season_map = last_season_by_player

    grouped: dict[tuple[Any, int, int], list[dict[str, Any]]] = defaultdict(list)
    for row in comp_rows:
        grouped[(row.get("player_id_identity"), row["season_identity"], row["team_id_identity"])].append(row)

    season_rows: list[dict[str, Any]] = []

    for (player_id, season, team_id) in sorted(grouped.keys(), key=lambda k: (k[0] if k[0] is not None else -1, k[1], k[2])):
        items = grouped[(player_id, season, team_id)]
        primary = max(
            items,
            key=lambda r: (r["minutes_participation"], r["appearances_participation"]),
        )

        # Participation sums
        appearances = sum(r["appearances_participation"] for r in items)
        lineups = sum(r["lineups_participation"] for r in items)
        minutes = sum(r["minutes_participation"] for r in items)
        sub_in = sum(r["sub_in_participation"] for r in items)
        sub_out = sum(r["sub_out_participation"] for r in items)
        bench = sum(r["bench_participation"] for r in items)
        captain_apps = sum(r["captain_apps_participation"] for r in items)

        # Minute-weighted rating across competitions with valid rating and minutes > 0
        rating_num = 0.0
        rating_den = 0
        for r in items:
            rt = r.get("rating_participation")
            mins = r["minutes_participation"]
            if rt is not None and mins > 0:
                rating_num += rt * mins
                rating_den += mins
        rating_weighted = round(rating_num / rating_den, 3) if rating_den > 0 else None

        # Offensive sums
        goals = sum(r["goals_offensive"] for r in items)
        assists = sum(r["assists_offensive"] for r in items)
        goal_contributions = goals + assists
        shots_total = sum(r["shots_total_offensive"] for r in items)
        shots_on = sum(r["shots_on_offensive"] for r in items)
        passes_total = sum(r["passes_total_offensive"] for r in items)
        passes_key = sum(r["passes_key_offensive"] for r in items)
        dribbles_attempts = sum(r["dribbles_attempts_offensive"] for r in items)
        dribbles_success = sum(r["dribbles_success_offensive"] for r in items)
        fouls_drawn = sum(r["fouls_drawn_offensive"] for r in items)
        penalties_won = sum(r["penalties_won_offensive"] for r in items)
        penalties_scored = sum(r["penalties_scored_offensive"] for r in items)
        penalties_missed = sum(r["penalties_missed_offensive"] for r in items)

        # Defensive sums
        tackles_total = sum(r["tackles_total_defensive"] for r in items)
        blocks = sum(r["blocks_defensive"] for r in items)
        interceptions = sum(r["interceptions_defensive"] for r in items)
        defensive_actions = tackles_total + blocks + interceptions
        duels_total = sum(r["duels_total_defensive"] for r in items)
        duels_won = sum(r["duels_won_defensive"] for r in items)
        dribbled_past = sum(r["dribbled_past_defensive"] for r in items)
        fouls_committed = sum(r["fouls_committed_defensive"] for r in items)
        penalties_committed = sum(r["penalties_committed_defensive"] for r in items)
        yellow_cards = sum(r["yellow_cards_defensive"] for r in items)
        yellowred_cards = sum(r["yellowred_cards_defensive"] for r in items)
        red_cards = sum(r["red_cards_defensive"] for r in items)
        goals_conceded = sum(r["goals_conceded_defensive"] for r in items)
        saves = sum(r["saves_defensive"] for r in items)
        penalties_saved = sum(r["penalties_saved_defensive"] for r in items)

        # Availability enrichment
        inj_raw = injuries_by_season.get(season) if injuries_by_season is not None else None
        availability = aggregate_injuries(inj_raw, appearances=appearances, team_id=team_id)

        # Club context & shares enrichment (strictly scoped to primary_league_id)
        team_stats = team_stats_by_key.get((season, team_id)) if team_stats_by_key is not None else None
        primary_league_id = primary.get("league_id_identity")
        if primary_league_id is not None:
            primary_league_items = [r for r in items if r.get("league_id_identity") == primary_league_id]
        else:
            primary_league_items = [primary]
        primary_league_totals = {
            "minutes_participation": sum(r["minutes_participation"] for r in primary_league_items),
            "goals_offensive": sum(r["goals_offensive"] for r in primary_league_items),
            "assists_offensive": sum(r["assists_offensive"] for r in primary_league_items),
            "yellow_cards_defensive": sum(r["yellow_cards_defensive"] for r in primary_league_items),
            "yellowred_cards_defensive": sum(r["yellowred_cards_defensive"] for r in primary_league_items),
            "red_cards_defensive": sum(r["red_cards_defensive"] for r in primary_league_items),
        }
        club_ctx = extract_team_context_and_share(team_stats, primary_league_row=primary_league_totals)

        # ClubElo enrichment
        elo_info = (elo_by_key or {}).get(
            (season, team_id),
            {
                "team_elo_elo": None,
                "league_avg_elo_elo": None,
                "team_vs_league_elo_diff_elo": None,
            },
        )

        # Transfermarkt enrichment (keyed by (player_id, team_id, season))
        market_info = (
            (market_by_record or {}).get((player_id, team_id, season))
            if player_id is not None
            else None
        ) or {}
        sub_position = market_info.get("sub_position_identity") or None
        preferred_foot = market_info.get("preferred_foot_identity") or "unknown"
        market_value_eur = market_info.get("market_value_eur_market")
        if market_value_eur == 0:
            market_value_eur = None
        contract_expiration = market_info.get("contract_expiration_date_market") or None

        distinct_leagues = {
            r.get("league_id_identity") or r.get("league_name_identity")
            for r in items
        }

        last_season_seen = last_season_map.get(player_id, season) if player_id is not None else season
        record_id = f"{player_id}_{team_id}_{season}"
        player_name = primary["player_name_identity"] or ""
        team_name = primary["team_name_identity"] or ""
        record_label = f"{player_name} | {team_name} | {season}"

        row: dict[str, Any] = {
            # 1. Identity
            "record_id_identity": record_id,
            "record_label_identity": record_label,
            "player_id_identity": primary["player_id_identity"],
            "player_name_identity": primary["player_name_identity"],
            "birth_date_identity": primary["birth_date_identity"],
            "age_identity": primary["age_identity"],
            "nationality_identity": primary["nationality_identity"],
            "position_identity": normalize_position(primary.get("position_identity")),
            "sub_position_identity": sub_position,
            "preferred_foot_identity": preferred_foot,
            "season_identity": season,
            "is_current_season_identity": season == active_season,
            "last_season_seen_identity": last_season_seen,
            "team_id_identity": team_id,
            "team_name_identity": primary["team_name_identity"],
            "primary_league_identity": primary["league_name_identity"],
            "primary_league_id_identity": primary.get("league_id_identity"),
            "primary_league_country_identity": primary.get("league_country_identity") or "",
            "competitions_count_identity": len(distinct_leagues),
            # 2. Participation
            "appearances_participation": appearances,
            "lineups_participation": lineups,
            "lineup_rate_pct_participation": _pct(lineups, appearances),
            "minutes_participation": minutes,
            "minutes_per_app_participation": round(minutes / appearances, 2) if appearances > 0 else None,
            "sub_in_participation": sub_in,
            "sub_out_participation": sub_out,
            "bench_participation": bench,
            "captain_apps_participation": captain_apps,
            "rating_weighted_participation": rating_weighted,
            # 3. Offensive
            "goals_offensive": goals,
            "goals_p90_offensive": _p90(goals, minutes),
            "assists_offensive": assists,
            "assists_p90_offensive": _p90(assists, minutes),
            "goal_contributions_offensive": goal_contributions,
            "ga_p90_offensive": _p90(goal_contributions, minutes),
            "shots_total_offensive": shots_total,
            "shots_total_p90_offensive": _p90(shots_total, minutes),
            "shots_on_offensive": shots_on,
            "shots_on_p90_offensive": _p90(shots_on, minutes),
            "shot_accuracy_pct_offensive": _pct(shots_on, shots_total),
            "goals_per_shot_offensive": _ratio(goals, shots_total),
            "passes_total_offensive": passes_total,
            "passes_total_p90_offensive": _p90(passes_total, minutes),
            "passes_key_offensive": passes_key,
            "passes_key_p90_offensive": _p90(passes_key, minutes),
            "dribbles_attempts_offensive": dribbles_attempts,
            "dribbles_attempts_p90_offensive": _p90(dribbles_attempts, minutes),
            "dribbles_success_offensive": dribbles_success,
            "dribbles_success_p90_offensive": _p90(dribbles_success, minutes),
            "dribble_success_pct_offensive": _pct(dribbles_success, dribbles_attempts),
            "fouls_drawn_offensive": fouls_drawn,
            "fouls_drawn_p90_offensive": _p90(fouls_drawn, minutes),
            "penalties_won_offensive": penalties_won,
            "penalties_scored_offensive": penalties_scored,
            "penalties_missed_offensive": penalties_missed,
            # 4. Defensive & Discipline
            "tackles_total_defensive": tackles_total,
            "tackles_total_p90_defensive": _p90(tackles_total, minutes),
            "blocks_defensive": blocks,
            "blocks_p90_defensive": _p90(blocks, minutes),
            "interceptions_defensive": interceptions,
            "interceptions_p90_defensive": _p90(interceptions, minutes),
            "defensive_actions_defensive": defensive_actions,
            "defensive_actions_p90_defensive": _p90(defensive_actions, minutes),
            "duels_total_defensive": duels_total,
            "duels_total_p90_defensive": _p90(duels_total, minutes),
            "duels_won_defensive": duels_won,
            "duels_won_p90_defensive": _p90(duels_won, minutes),
            "duels_won_pct_defensive": _pct(duels_won, duels_total),
            "dribbled_past_defensive": dribbled_past,
            "dribbled_past_p90_defensive": _p90(dribbled_past, minutes),
            "fouls_committed_defensive": fouls_committed,
            "fouls_committed_p90_defensive": _p90(fouls_committed, minutes),
            "penalties_committed_defensive": penalties_committed,
            "yellow_cards_defensive": yellow_cards,
            "yellow_cards_p90_defensive": _p90(yellow_cards, minutes),
            "yellowred_cards_defensive": yellowred_cards,
            "red_cards_defensive": red_cards,
            "goals_conceded_defensive": goals_conceded,
            "goals_conceded_p90_defensive": _p90(goals_conceded, minutes),
            "saves_defensive": saves,
            "saves_p90_defensive": _p90(saves, minutes),
            "penalties_saved_defensive": penalties_saved,
            # 5. Availability
            **availability,
            # 6. Club Context & Share
            **club_ctx,
            # 7. Elo
            "team_elo_elo": elo_info.get("team_elo_elo"),
            "league_avg_elo_elo": elo_info.get("league_avg_elo_elo"),
            "team_vs_league_elo_diff_elo": elo_info.get("team_vs_league_elo_diff_elo"),
            # 8. Market Value & Contract
            "market_value_eur_market": market_value_eur,
            "contract_expiration_date_market": contract_expiration,
        }
        season_rows.append(row)

    backfill_missing_positions(season_rows)
    return season_rows


def backfill_missing_positions(season_rows: list[dict[str, Any]]) -> int:
    """Fill missing ``position_identity`` using the player's most recent known position <= season.

    Searches other stints of the same ``player_id`` with ``candidate_season <= row_season``
    (preferring the latest season, breaking ties by highest minutes played). If no prior or
    same-season position exists, leaves ``position_identity`` empty.
    """
    known_by_player: dict[Any, list[tuple[int, int, str]]] = defaultdict(list)
    for row in season_rows:
        pos = (row.get("position_identity") or "").strip()
        pid = row.get("player_id_identity")
        season = row.get("season_identity")
        if pos and pid is not None and season is not None:
            mins = int(row.get("minutes_participation") or 0)
            known_by_player[pid].append((int(season), mins, pos))

    for candidates in known_by_player.values():
        candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)

    filled = 0
    for row in season_rows:
        pos = (row.get("position_identity") or "").strip()
        if pos:
            continue
        pid = row.get("player_id_identity")
        season = row.get("season_identity")
        if pid is None or season is None:
            continue
        row_season = int(season)
        for cand_season, _cand_mins, cand_pos in known_by_player.get(pid, ()):
            if cand_season <= row_season:
                row["position_identity"] = cand_pos
                filled += 1
                break
    return filled
