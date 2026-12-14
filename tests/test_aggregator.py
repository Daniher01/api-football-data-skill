"""Unit tests for api-football-data skill (schema, aggregator, clubelo, client, CLI)."""

from __future__ import annotations

import gzip
import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.aggregator import (
    BY_SEASON_COLUMNS,
    aggregate_by_season,
    aggregate_injuries,
    extract_competition_rows,
    extract_team_context_and_share,
    is_included_competition,
    normalize_position,
)
from scripts.client import (
    ApiFootballClient,
    CircuitBreakerOpenError,
    PlanRestrictionError,
    load_api_key,
)
from scripts.clubelo import ClubEloClient
from scripts.raw_store import RawDataLakeStore
from scripts.transfermarkt import TransfermarktClient, empty_market_record
from scripts import fetch_player_history


PROJECT_ROOT = Path(__file__).resolve().parent.parent
SILVER_DICTIONARY_PATH = PROJECT_ROOT / "docs" / "SILVER.md"

VALID_SUFFIXES = (
    "_identity",
    "_participation",
    "_offensive",
    "_defensive",
    "_availability",
    "_club_context",
    "_club_share",
    "_elo",
    "_market",
)


def _sample_player_payload() -> dict[int, list[dict]]:
    return {
        2024: [
            {
                "player": {
                    "id": 6009,
                    "name": "J. Alvarez",
                    "age": 25,
                    "birth": {"date": "2000-01-31"},
                    "nationality": "Argentina",
                },
                "statistics": [
                    {
                        "team": {"id": 530, "name": "Atletico Madrid"},
                        "league": {"id": 140, "name": "La Liga", "country": "Spain", "season": 2024},
                        "games": {
                            "appearences": 20,
                            "lineups": 18,
                            "minutes": 1800,
                            "position": "Attacker",
                            "rating": "7.50",
                            "captain": False,
                        },
                        "substitutes": {"in": 2, "out": 5, "bench": 2},
                        "shots": {"total": 40, "on": 20},
                        "goals": {"total": 10, "assists": 4, "conceded": 0, "saves": None},
                        "passes": {"total": 500, "key": 30},
                        "tackles": {"total": 15, "blocks": 3, "interceptions": 7},
                        "duels": {"total": 100, "won": 55},
                        "dribbles": {"attempts": 30, "success": 18, "past": 10},
                        "fouls": {"drawn": 22, "committed": 14},
                        "cards": {"yellow": 3, "yellowred": 0, "red": 0},
                        "penalty": {"won": 1, "commited": 0, "scored": 2, "missed": 0, "saved": 0},
                    },
                    {
                        "team": {"id": 530, "name": "Atletico Madrid"},
                        "league": {"id": 2, "name": "UEFA Champions League", "country": "World", "season": 2024},
                        "games": {
                            "appearences": 10,
                            "lineups": 10,
                            "minutes": 900,
                            "position": "Attacker",
                            "rating": "8.10",
                            "captain": True,
                        },
                        "substitutes": {"in": 0, "out": 2, "bench": 0},
                        "shots": {"total": 20, "on": 10},
                        "goals": {"total": 5, "assists": 2, "conceded": 0, "saves": None},
                        "passes": {"total": 250, "key": 15},
                        "tackles": {"total": 5, "blocks": 2, "interceptions": 3},
                        "duels": {"total": 50, "won": 20},
                        "dribbles": {"attempts": 10, "success": 6, "past": 5},
                        "fouls": {"drawn": 8, "committed": 6},
                        "cards": {"yellow": 1, "yellowred": 0, "red": 1},
                        "penalty": {"won": 0, "commited": 0, "scored": 1, "missed": 1, "saved": 0},
                    },
                    {
                        # Should be filtered out by default (national team)
                        "team": {"id": 26, "name": "Argentina"},
                        "league": {"id": 9, "name": "Copa America", "country": "World", "season": 2024},
                        "games": {
                            "appearences": 5,
                            "lineups": 5,
                            "minutes": 450,
                            "position": "Attacker",
                            "rating": "7.80",
                            "captain": False,
                        },
                        "substitutes": {"in": 0, "out": 1, "bench": 0},
                        "shots": {"total": 10, "on": 5},
                        "goals": {"total": 2, "assists": 0},
                        "passes": {"total": 100, "key": 5},
                        "tackles": {"total": 2, "blocks": 0, "interceptions": 1},
                        "duels": {"total": 20, "won": 10},
                        "dribbles": {"attempts": 5, "success": 2, "past": 1},
                        "fouls": {"drawn": 4, "committed": 2},
                        "cards": {"yellow": 0, "yellowred": 0, "red": 0},
                        "penalty": {"won": 0, "commited": 0, "scored": 0, "missed": 0, "saved": 0},
                    },
                    {
                        # Should always be filtered out (friendly)
                        "team": {"id": 530, "name": "Atletico Madrid"},
                        "league": {"id": 667, "name": "Friendlies Clubs", "country": "World", "season": 2024},
                        "games": {"appearences": 2, "lineups": 2, "minutes": 180, "position": "Attacker"},
                    },
                ],
            }
        ]
    }


def _sample_team_stats() -> dict:
    return {
        "lineups": [
            {"formation": "4-4-2", "played": 22},
            {"formation": "3-5-2", "played": 8},
        ],
        "fixtures": {
            "played": {"home": 15, "away": 15, "total": 30},
            "wins": {"home": 12, "away": 6, "total": 18},
        },
        "goals": {
            "for": {"total": {"home": 35, "away": 25, "total": 60}},
            "against": {"total": {"home": 10, "away": 14, "total": 24}},
        },
        "clean_sheet": {"home": 9, "away": 6, "total": 15},
        "cards": {
            "yellow": {
                "0-15": {"total": 5},
                "16-30": {"total": 10},
                "31-45": {"total": 15},
                "46-60": {"total": 10},
                "61-75": {"total": 10},
                "76-90": {"total": 8},
            },
            "red": {
                "76-90": {"total": 2},
            },
        },
    }


class TestSchemaMatchesDataDictionary(unittest.TestCase):
    def test_exact_columns_and_order_match_data_dictionary(self) -> None:
        text = SILVER_DICTIONARY_PATH.read_text(encoding="utf-8")
        # Extract first-column backtick-wrapped identifiers from markdown tables
        dict_columns = re.findall(r"^\|\s*`([a-z0-9_]+)`\s*\|", text, flags=re.MULTILINE)
        self.assertEqual(
            BY_SEASON_COLUMNS,
            dict_columns,
            "BY_SEASON_COLUMNS must match docs/SILVER.md column names and order 100%.",
        )
        for col in BY_SEASON_COLUMNS:
            self.assertTrue(
                col.endswith(VALID_SUFFIXES),
                f"Column {col!r} does not end with a valid domain suffix.",
            )


class TestCompetitionFiltering(unittest.TestCase):
    def test_official_club_competitions_included_and_friendlies_excluded(self) -> None:
        self.assertTrue(is_included_competition("La Liga"))
        self.assertTrue(is_included_competition("UEFA Champions League"))
        self.assertTrue(is_included_competition("FIFA Club World Cup"))
        self.assertTrue(is_included_competition("Copa Libertadores"))

        self.assertFalse(is_included_competition("Friendlies"))
        self.assertFalse(is_included_competition("Friendlies Clubs"))
        self.assertFalse(is_included_competition("World Cup"))
        self.assertFalse(is_included_competition("Copa America"))
        self.assertFalse(is_included_competition("UEFA Nations League"))
        self.assertFalse(is_included_competition("Euro Championship"))

        self.assertTrue(is_included_competition("Copa America", include_international=True))
        self.assertFalse(is_included_competition("Friendlies", include_international=True))


class TestAggregatorMath(unittest.TestCase):
    def test_weighted_rating_p90_and_recalculated_pct(self) -> None:
        comp_rows = extract_competition_rows(_sample_player_payload(), include_international=False)
        self.assertEqual(len(comp_rows), 2)

        season_rows = aggregate_by_season(
            comp_rows=comp_rows,
            injuries_by_season=None,
            team_stats_by_key={(2024, 530): _sample_team_stats()},
            elo_by_key={(2024, 530): {"team_elo_elo": 1860.5, "league_avg_elo_elo": 1710.2, "team_vs_league_elo_diff_elo": 150.3}},
        )
        self.assertEqual(len(season_rows), 1)
        row = season_rows[0]

        # Exact schema keys
        self.assertEqual(list(row.keys()), BY_SEASON_COLUMNS)

        # Identity
        self.assertEqual(row["age_identity"], 24)
        self.assertEqual(row["primary_league_identity"], "La Liga")
        self.assertEqual(row["primary_league_id_identity"], 140)
        self.assertEqual(row["primary_league_country_identity"], "Spain")
        self.assertEqual(row["competitions_count_identity"], 2)

        # Participation & weighted rating: (7.50*1800 + 8.10*900) / 2700 = 7.700
        self.assertEqual(row["appearances_participation"], 30)
        self.assertEqual(row["lineups_participation"], 28)
        self.assertEqual(row["minutes_participation"], 2700)
        self.assertAlmostEqual(row["lineup_rate_pct_participation"], 93.33, places=2)
        self.assertAlmostEqual(row["minutes_per_app_participation"], 90.0, places=2)
        self.assertAlmostEqual(row["rating_weighted_participation"], 7.7, places=3)

        # Offensive totals, p90 (minutes=2700 => 30 ninety-min units), and recalculated pct
        self.assertEqual(row["goals_offensive"], 15)
        self.assertAlmostEqual(row["goals_p90_offensive"], 0.5, places=3)
        self.assertEqual(row["assists_offensive"], 6)
        self.assertAlmostEqual(row["assists_p90_offensive"], 0.2, places=3)
        self.assertEqual(row["goal_contributions_offensive"], 21)
        self.assertAlmostEqual(row["ga_p90_offensive"], 0.7, places=3)
        self.assertAlmostEqual(row["shot_accuracy_pct_offensive"], 50.0, places=2)
        self.assertAlmostEqual(row["goals_per_shot_offensive"], 0.25, places=3)
        self.assertAlmostEqual(row["dribble_success_pct_offensive"], 60.0, places=2)

        # Defensive totals & recalculated pct
        self.assertEqual(row["defensive_actions_defensive"], 35)
        self.assertAlmostEqual(row["duels_won_pct_defensive"], 50.0, places=2)

        # Club context & primary-league scoped club shares
        self.assertEqual(row["primary_formation_club_context"], "4-4-2")
        self.assertEqual(row["matches_club_context"], 30)
        self.assertAlmostEqual(row["win_rate_pct_club_context"], 60.0, places=2)
        self.assertAlmostEqual(row["goals_for_pg_club_context"], 2.0, places=2)
        self.assertAlmostEqual(row["goals_against_pg_club_context"], 0.8, places=2)
        self.assertAlmostEqual(row["clean_sheet_pct_club_context"], 50.0, places=2)

        # Primary league (La Liga): 1800 / (30*90) = 66.67%, goals 10/60 = 16.67%, G+A 14/60 = 23.33%, cards 3/60 = 5.0%
        self.assertAlmostEqual(row["minutes_share_pct_club_share"], 66.67, places=2)
        self.assertAlmostEqual(row["goal_share_pct_club_share"], 16.67, places=2)
        self.assertAlmostEqual(row["ga_share_pct_club_share"], 23.33, places=2)
        self.assertAlmostEqual(row["card_share_pct_club_share"], 5.0, places=2)

        # Elo
        self.assertEqual(row["team_elo_elo"], 1860.5)
        self.assertEqual(row["league_avg_elo_elo"], 1710.2)
        self.assertEqual(row["team_vs_league_elo_diff_elo"], 150.3)

    def test_zero_minutes_yields_none_for_p90(self) -> None:
        payload = {
            2024: [
                {
                    "player": {"id": 1, "name": "Bench Player", "birth": {"date": "2002-05-10"}, "nationality": "Spain"},
                    "statistics": [
                        {
                            "team": {"id": 10, "name": "Club X"},
                            "league": {"id": 140, "name": "La Liga", "season": 2024},
                            "games": {"appearences": 0, "lineups": 0, "minutes": 0, "position": "Midfielder"},
                            "substitutes": {"in": 0, "out": 0, "bench": 5},
                        }
                    ],
                }
            ]
        }
        comp_rows = extract_competition_rows(payload)
        season_rows = aggregate_by_season(comp_rows)
        self.assertEqual(len(season_rows), 1)
        self.assertEqual(season_rows[0]["record_label_identity"], "Bench Player | Club X | 2024")
        self.assertEqual(season_rows[0]["last_season_seen_identity"], 2024)
        self.assertIsNone(season_rows[0]["goals_p90_offensive"])
        self.assertIsNone(season_rows[0]["tackles_total_p90_defensive"])
        self.assertIsNone(season_rows[0]["rating_weighted_participation"])

    def test_normalize_position_maps_forward_variants_to_attacker(self) -> None:
        self.assertEqual(normalize_position("Forward"), "Attacker")
        self.assertEqual(normalize_position("forward"), "Attacker")
        self.assertEqual(normalize_position("Attacker"), "Attacker")
        self.assertEqual(normalize_position("Striker"), "Attacker")
        self.assertEqual(normalize_position("Winger"), "Attacker")
        self.assertEqual(normalize_position("Midfielder"), "Midfielder")
        self.assertEqual(normalize_position("Defender"), "Defender")
        self.assertEqual(normalize_position("Goalkeeper"), "Goalkeeper")
        self.assertIsNone(normalize_position(""))
        self.assertIsNone(normalize_position(None))
        self.assertIsNone(normalize_position("Unknown"))

        payload = {
            2024: [
                {
                    "player": {"id": 874, "name": "Cristiano Ronaldo", "birth": {"date": "1985-02-05"}, "nationality": "Portugal"},
                    "statistics": [
                        {
                            "team": {"id": 2939, "name": "Al-Nassr"},
                            "league": {"id": 307, "name": "Pro League", "country": "Saudi Arabia", "season": 2024},
                            "games": {"appearences": 30, "lineups": 30, "minutes": 2650, "position": "Forward"},
                            "substitutes": {"in": 0, "out": 2, "bench": 0},
                        }
                    ],
                }
            ]
        }
        comp_rows = extract_competition_rows(payload)
        self.assertEqual(len(comp_rows), 1)
        self.assertEqual(comp_rows[0]["position_identity"], "Attacker")

        # Also verify aggregate_by_season normalizes raw position_identity if passed directly
        comp_rows[0]["position_identity"] = "Forward"
        season_rows = aggregate_by_season(comp_rows)
        self.assertEqual(len(season_rows), 1)
        self.assertEqual(season_rows[0]["position_identity"], "Attacker")

    def test_club_shares_scoped_to_primary_league_and_capped_at_100(self) -> None:
        payload = {
            2024: [
                {
                    "player": {"id": 77, "name": "Ironman", "birth": {"date": "1998-06-01"}, "nationality": "Spain"},
                    "statistics": [
                        {
                            "team": {"id": 530, "name": "Atletico Madrid"},
                            "league": {"id": 140, "name": "La Liga", "country": "Spain", "season": 2024},
                            "games": {
                                "appearences": 30,
                                "lineups": 30,
                                "minutes": 2700,
                                "position": "Attacker",
                            },
                            "substitutes": {"in": 0, "out": 0, "bench": 0},
                            "goals": {"total": 20, "assists": 10},
                            "cards": {"yellow": 6, "yellowred": 0, "red": 0},
                        },
                        {
                            "team": {"id": 530, "name": "Atletico Madrid"},
                            "league": {"id": 2, "name": "UEFA Champions League", "country": "World", "season": 2024},
                            "games": {
                                "appearences": 10,
                                "lineups": 10,
                                "minutes": 900,
                                "position": "Attacker",
                            },
                            "substitutes": {"in": 0, "out": 0, "bench": 0},
                            "goals": {"total": 12, "assists": 4},
                            "cards": {"yellow": 3, "yellowred": 0, "red": 1},
                        },
                    ],
                }
            ]
        }
        comp_rows = extract_competition_rows(payload)
        season_rows = aggregate_by_season(
            comp_rows=comp_rows,
            team_stats_by_key={(2024, 530): _sample_team_stats()},  # 30 matches, 60 GF, 60 cards
        )
        self.assertEqual(len(season_rows), 1)
        row = season_rows[0]
        # Total minutes across comps = 3600, but primary league = 2700 / (30*90) = 100.0%
        self.assertEqual(row["minutes_participation"], 3600)
        self.assertEqual(row["minutes_share_pct_club_share"], 100.0)
        self.assertLessEqual(row["minutes_share_pct_club_share"], 100.0)
        # Primary league goals = 20/60 = 33.33% (not 32/60), G+A = 30/60 = 50.0%, cards = 6/60 = 10.0%
        self.assertAlmostEqual(row["goal_share_pct_club_share"], 33.33, places=2)
        self.assertAlmostEqual(row["ga_share_pct_club_share"], 50.0, places=2)
        self.assertAlmostEqual(row["card_share_pct_club_share"], 10.0, places=2)

        # Extra time / stale team_stats edge case: player_minutes > played*90 must cap at 100.0
        extra_time_row = {
            "minutes_participation": 2760,
            "goals_offensive": 65,
            "assists_offensive": 10,
            "yellow_cards_defensive": 70,
            "yellowred_cards_defensive": 0,
            "red_cards_defensive": 0,
        }
        capped = extract_team_context_and_share(_sample_team_stats(), primary_league_row=extra_time_row)
        self.assertEqual(capped["minutes_share_pct_club_share"], 100.0)
        self.assertEqual(capped["goal_share_pct_club_share"], 100.0)
        self.assertEqual(capped["ga_share_pct_club_share"], 100.0)
        self.assertEqual(capped["card_share_pct_club_share"], 100.0)


class TestInjuryAggregation(unittest.TestCase):
    def test_injury_vs_suspension_and_episode_clustering(self) -> None:
        injuries = [
            # Episode 1 (2 matches within 7 days)
            {
                "player": {"reason": "Muscle Injury", "type": "Missing Fixture"},
                "team": {"id": 530},
                "fixture": {"id": 101, "date": "2024-09-01T18:00:00+00:00"},
            },
            {
                "player": {"reason": "Muscle Injury", "type": "Missing Fixture"},
                "team": {"id": 530},
                "fixture": {"id": 102, "date": "2024-09-08T18:00:00+00:00"},
            },
            # Duplicate fixture ID should be ignored
            {
                "player": {"reason": "Muscle Injury", "type": "Missing Fixture"},
                "team": {"id": 530},
                "fixture": {"id": 102, "date": "2024-09-08T18:00:00+00:00"},
            },
            # Episode 2 (gap > 14 days)
            {
                "player": {"reason": "Knee Injury", "type": "Missing Fixture"},
                "team": {"id": 530},
                "fixture": {"id": 110, "date": "2024-11-10T18:00:00+00:00"},
            },
            # Suspensions (should NOT count as injuries)
            {
                "player": {"reason": "Yellow Cards", "type": "Missing Fixture"},
                "team": {"id": 530},
                "fixture": {"id": 120, "date": "2024-12-01T18:00:00+00:00"},
            },
            {
                "player": {"reason": "Red Card", "type": "Suspended"},
                "team": {"id": 530},
                "fixture": {"id": 125, "date": "2025-01-15T18:00:00+00:00"},
            },
            # Different team should be ignored
            {
                "player": {"reason": "Ankle Injury", "type": "Missing Fixture"},
                "team": {"id": 999},
                "fixture": {"id": 130, "date": "2025-02-01T18:00:00+00:00"},
            },
        ]

        res = aggregate_injuries(injuries, appearances=25, team_id=530)
        self.assertEqual(res["injury_fixtures_missed_availability"], 3)
        self.assertEqual(res["injury_episodes_availability"], 2)
        self.assertEqual(res["injury_reasons_availability"], "Muscle Injury; Knee Injury")
        self.assertEqual(res["suspension_fixtures_missed_availability"], 2)
        # 25 / (25 + 3 + 2) * 100 = 83.33%
        self.assertAlmostEqual(res["availability_rate_pct_availability"], 83.33, places=2)


class TestClubElo(unittest.TestCase):
    def test_alias_matching_league_avg_and_fallback(self) -> None:
        sample_csv = (
            "Rank,Club,Country,Level,Elo,From,To\n"
            "1,Paris SG,FRA,1,1950.4,2024-01-15,2024-01-16\n"
            "20,Monaco,FRA,1,1750.0,2024-01-15,2024-01-16\n"
            "30,Lille,FRA,1,1700.2,2024-01-15,2024-01-16\n"
            "5,Real Madrid,ESP,1,1980.0,2024-01-15,2024-01-16\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            client = ClubEloClient(cache_dir=Path(tmp), use_cache=False)
            with mock.patch.object(client, "_fetch_raw_csv", return_value=sample_csv):
                psg = client.lookup_team_elo("Paris Saint Germain", 2024)
                self.assertEqual(psg["team_elo_elo"], 1950.4)
                # Avg FRA L1 = (1950.4 + 1750.0 + 1700.2) / 3 = 1800.2
                self.assertEqual(psg["league_avg_elo_elo"], 1800.2)
                self.assertEqual(psg["team_vs_league_elo_diff_elo"], 150.2)

                unknown = client.lookup_team_elo("Nonexistent South American FC", 2024)
                self.assertIsNone(unknown["team_elo_elo"])
                self.assertIsNone(unknown["league_avg_elo_elo"])
                self.assertIsNone(unknown["team_vs_league_elo_diff_elo"])


class TestClientCircuitBreakerAndCache(unittest.TestCase):
    def test_circuit_breaker_opens_when_remaining_day_low(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = ApiFootballClient(api_key="test-key", cache_dir=Path(tmp), use_cache=False)
            client.state.remaining_day = 1
            with self.assertRaises(CircuitBreakerOpenError):
                client.get("/players", {"id": 6009, "season": 2024})
            self.assertTrue(client.state.circuit_open)

    def test_plan_restriction_does_not_trip_circuit_or_cache(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = ApiFootballClient(api_key="test-key", cache_dir=Path(tmp), use_cache=True)
            plan_err_body = json.dumps(
                {"errors": {"plan": "Free plans do not have access to this season."}, "response": []}
            ).encode("utf-8")
            headers = {"x-ratelimit-remaining": "9", "x-ratelimit-requests-remaining": "95"}

            with mock.patch.object(client, "_http_get", return_value=(200, headers, plan_err_body)):
                with self.assertRaises(PlanRestrictionError):
                    client.get("/players", {"id": 6009, "season": 2019})

            # Circuit must remain CLOSED and error must NOT be cached
            self.assertFalse(client.state.circuit_open)
            self.assertEqual(client.state.consecutive_failures, 0)
            self.assertEqual(list(Path(tmp).glob("*.json")), [])

    def test_load_api_key_from_dotenv(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dotenv = Path(tmp) / ".env"
            dotenv.write_text('API_FOOTBALL_KEY="secret-from-dotenv"\n', encoding="utf-8")
            with mock.patch.dict("os.environ", {}, clear=True):
                self.assertEqual(load_api_key(dotenv_path=dotenv), "secret-from-dotenv")


class TestCliSingleCsvDefault(unittest.TestCase):
    def test_cli_exports_only_by_season_csv_by_default(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            out_dir = Path(tmp) / "out"
            sample_payload = _sample_player_payload()[2024]
            with (
                mock.patch.object(fetch_player_history, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_player_stats", return_value=sample_payload),
                mock.patch.object(ApiFootballClient, "get_player_injuries", return_value=[]),
                mock.patch.object(ApiFootballClient, "get_team_statistics", return_value=_sample_team_stats()),
                mock.patch.object(
                    ClubEloClient,
                    "lookup_team_elo",
                    return_value={"team_elo_elo": 1860.0, "league_avg_elo_elo": 1710.0, "team_vs_league_elo_diff_elo": 150.0},
                ),
                mock.patch.object(
                    TransfermarktClient,
                    "lookup_player_season",
                    return_value=empty_market_record(),
                ),
            ):
                rc = fetch_player_history.main(
                    ["--player-id", "6009", "--seasons", "2024", "--raw-dir", str(raw_dir), "--out-dir", str(out_dir)]
                )
                self.assertEqual(rc, 0)
                files = sorted(p.name for p in out_dir.iterdir())
                self.assertEqual(files, ["j-alvarez_by_season.csv"])

                # With --debug-artifacts, all 3 files should be exported
                rc_debug = fetch_player_history.main(
                    [
                        "--player-id",
                        "6009",
                        "--seasons",
                        "2024",
                        "--raw-dir",
                        str(raw_dir),
                        "--out-dir",
                        str(out_dir),
                        "--debug-artifacts",
                    ]
                )
                self.assertEqual(rc_debug, 0)
                files_debug = sorted(p.name for p in out_dir.iterdir())
                self.assertEqual(
                    files_debug,
                    [
                        "j-alvarez_by_competition.csv",
                        "j-alvarez_by_season.csv",
                        "j-alvarez_sample_raw.json",
                    ],
                )


def _sample_barcelona_player_payload(player_id: int, player_name: str, goals: int = 4) -> list[dict]:
    return [
        {
            "player": {
                "id": player_id,
                "name": player_name,
                "age": 22,
                "birth": {"date": "2002-11-25"},
                "nationality": "Spain",
            },
            "statistics": [
                {
                    "team": {"id": 529, "name": "Barcelona"},
                    "league": {"id": 140, "name": "La Liga", "country": "Spain", "season": 2024},
                    "games": {
                        "appearences": 28,
                        "lineups": 26,
                        "minutes": 2340,
                        "position": "Midfielder",
                        "rating": "7.65",
                        "captain": False,
                    },
                    "substitutes": {"in": 2, "out": 6, "bench": 2},
                    "shots": {"total": 25, "on": 12},
                    "goals": {"total": goals, "assists": 6, "conceded": 0, "saves": None},
                    "passes": {"total": 1800, "key": 55},
                    "tackles": {"total": 40, "blocks": 5, "interceptions": 22},
                    "duels": {"total": 210, "won": 120},
                    "dribbles": {"attempts": 60, "success": 42, "past": 18},
                    "fouls": {"drawn": 45, "committed": 15},
                    "cards": {"yellow": 3, "yellowred": 0, "red": 0},
                    "penalty": {"won": 0, "commited": 0, "scored": 0, "missed": 0, "saved": 0},
                }
            ],
        }
    ]


class TestBronzeRawDataLakeAndOffline(unittest.TestCase):
    def test_exact_hierarchical_paths_and_no_records_marker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            out_dir = Path(tmp) / "gold"
            pedri_payload = _sample_barcelona_player_payload(133609, "Pedri")
            pedri_injuries = [
                {
                    "player": {"reason": "Muscle Injury", "type": "Missing Fixture"},
                    "team": {"id": 529},
                    "fixture": {"id": 901, "date": "2024-10-05T18:00:00+00:00"},
                }
            ]

            with (
                mock.patch.object(fetch_player_history, "load_api_key", return_value="dummy-key"),
                mock.patch.object(
                    ApiFootballClient,
                    "get_player_stats",
                    side_effect=lambda pid, season: pedri_payload if season == 2024 else [],
                ),
                mock.patch.object(ApiFootballClient, "get_player_injuries", return_value=pedri_injuries),
                mock.patch.object(ApiFootballClient, "get_team_statistics", return_value=_sample_team_stats()),
                mock.patch.object(
                    ClubEloClient,
                    "lookup_team_elo",
                    return_value={"team_elo_elo": 1910.0, "league_avg_elo_elo": 1720.0, "team_vs_league_elo_diff_elo": 190.0},
                ),
                mock.patch.object(
                    TransfermarktClient,
                    "lookup_player_season",
                    return_value=empty_market_record(),
                ),
            ):
                rc = fetch_player_history.main(
                    [
                        "--player-id",
                        "133609",
                        "--seasons",
                        "2019,2024",
                        "--raw-dir",
                        str(raw_dir),
                        "--out-dir",
                        str(out_dir),
                    ]
                )
                self.assertEqual(rc, 0)

            expected_stats = (
                raw_dir
                / "season=2024"
                / "league=140_la-liga"
                / "club=529_barcelona"
                / "players"
                / "133609_pedri"
                / "stats.json"
            )
            expected_injuries = expected_stats.parent / "injuries.json"
            expected_team_stats = (
                raw_dir / "season=2024" / "league=140_la-liga" / "club=529_barcelona" / "team_statistics.json"
            )
            expected_no_records = raw_dir / "season=2019" / "_no_records" / "133609_stats.json"

            self.assertTrue(expected_stats.is_file(), f"Missing {expected_stats}")
            self.assertTrue(expected_injuries.is_file(), f"Missing {expected_injuries}")
            self.assertTrue(expected_team_stats.is_file(), f"Missing {expected_team_stats}")
            self.assertTrue(expected_no_records.is_file(), f"Missing {expected_no_records}")

            store = RawDataLakeStore(raw_dir=raw_dir)
            self.assertEqual(store.list_cached_seasons(133609), [2019, 2024])
            self.assertTrue((out_dir / "pedri_by_season.csv").is_file())

    def test_second_run_hits_raw_lake_with_zero_api_calls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            out_dir = Path(tmp) / "gold"
            pedri_payload = _sample_barcelona_player_payload(133609, "Pedri")

            with (
                mock.patch.object(fetch_player_history, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_player_stats", return_value=pedri_payload) as mock_stats,
                mock.patch.object(ApiFootballClient, "get_player_injuries", return_value=[]) as mock_inj,
                mock.patch.object(ApiFootballClient, "get_team_statistics", return_value=_sample_team_stats()) as mock_team,
                mock.patch.object(
                    ClubEloClient,
                    "lookup_team_elo",
                    return_value={"team_elo_elo": 1910.0, "league_avg_elo_elo": 1720.0, "team_vs_league_elo_diff_elo": 190.0},
                ),
                mock.patch.object(
                    TransfermarktClient,
                    "lookup_player_season",
                    return_value=empty_market_record(),
                ),
            ):
                rc1 = fetch_player_history.main(
                    ["--player-id", "133609", "--seasons", "2024", "--raw-dir", str(raw_dir), "--out-dir", str(out_dir)]
                )
                self.assertEqual(rc1, 0)
                self.assertEqual(mock_stats.call_count, 1)
                self.assertEqual(mock_inj.call_count, 1)
                self.assertEqual(mock_team.call_count, 1)

                mock_stats.reset_mock()
                mock_inj.reset_mock()
                mock_team.reset_mock()

                rc2 = fetch_player_history.main(
                    ["--player-id", "133609", "--seasons", "2024", "--raw-dir", str(raw_dir), "--out-dir", str(out_dir)]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(mock_stats.call_count, 0)
                self.assertEqual(mock_inj.call_count, 0)
                self.assertEqual(mock_team.call_count, 0)

    def test_teammate_reuses_shared_team_statistics_with_zero_team_api_calls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            out_dir = Path(tmp) / "gold"
            pedri_payload = _sample_barcelona_player_payload(133609, "Pedri", goals=4)
            yamal_payload = _sample_barcelona_player_payload(386828, "Lamine Yamal", goals=9)

            def stats_side_effect(pid: int, _season: int) -> list[dict]:
                return pedri_payload if pid == 133609 else yamal_payload

            with (
                mock.patch.object(fetch_player_history, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_player_stats", side_effect=stats_side_effect),
                mock.patch.object(ApiFootballClient, "get_player_injuries", return_value=[]),
                mock.patch.object(ApiFootballClient, "get_team_statistics", return_value=_sample_team_stats()) as mock_team,
                mock.patch.object(
                    ClubEloClient,
                    "lookup_team_elo",
                    return_value={"team_elo_elo": 1910.0, "league_avg_elo_elo": 1720.0, "team_vs_league_elo_diff_elo": 190.0},
                ),
                mock.patch.object(
                    TransfermarktClient,
                    "lookup_player_season",
                    return_value=empty_market_record(),
                ),
            ):
                rc1 = fetch_player_history.main(
                    ["--player-id", "133609", "--seasons", "2024", "--raw-dir", str(raw_dir), "--out-dir", str(out_dir)]
                )
                self.assertEqual(rc1, 0)
                self.assertEqual(mock_team.call_count, 1)

                mock_team.reset_mock()

                rc2 = fetch_player_history.main(
                    ["--player-id", "386828", "--seasons", "2024", "--raw-dir", str(raw_dir), "--out-dir", str(out_dir)]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(mock_team.call_count, 0)
                self.assertTrue((out_dir / "lamine-yamal_by_season.csv").is_file())
                # Original teammate's raw stats must still be preserved (never deleted)
                self.assertTrue(
                    (
                        raw_dir
                        / "season=2024"
                        / "league=140_la-liga"
                        / "club=529_barcelona"
                        / "players"
                        / "133609_pedri"
                        / "stats.json"
                    ).is_file()
                )

    def test_offline_mode_regenerates_gold_csv_without_api_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            out_dir = Path(tmp) / "gold"
            store = RawDataLakeStore(raw_dir=raw_dir)

            pedri_payload = _sample_barcelona_player_payload(133609, "Pedri", goals=6)
            store.save_player_stats(
                player_id=133609,
                player_name="Pedri",
                season=2024,
                league_id=140,
                league_name="La Liga",
                team_id=529,
                team_name="Barcelona",
                payload={"endpoint": "/players", "player_id": 133609, "season": 2024, "response": pedri_payload},
            )
            store.save_player_injuries(
                player_id=133609,
                player_name="Pedri",
                season=2024,
                league_id=140,
                league_name="La Liga",
                team_id=529,
                team_name="Barcelona",
                payload={"endpoint": "/injuries", "player_id": 133609, "season": 2024, "response": []},
            )
            store.save_team_statistics(
                season=2024,
                league_id=140,
                league_name="La Liga",
                team_id=529,
                team_name="Barcelona",
                payload={
                    "endpoint": "/teams/statistics",
                    "season": 2024,
                    "league_id": 140,
                    "team_id": 529,
                    "response": _sample_team_stats(),
                },
            )

            with (
                mock.patch.dict("os.environ", {}, clear=True),
                mock.patch.object(fetch_player_history, "load_api_key", return_value=None),
                mock.patch.object(ApiFootballClient, "_http_get", side_effect=AssertionError("Network call forbidden in --offline")),
            ):
                rc = fetch_player_history.main(
                    ["--player-id", "133609", "--offline", "--raw-dir", str(raw_dir), "--out-dir", str(out_dir)]
                )
                self.assertEqual(rc, 0)

            gold_csv = out_dir / "pedri_by_season.csv"
            self.assertTrue(gold_csv.is_file())
            content = gold_csv.read_text(encoding="utf-8")
            self.assertIn("Pedri", content)
            self.assertIn("4-4-2", content)


class TestTransfermarktClient(unittest.TestCase):
    @staticmethod
    def _write_gz(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(path, "wt", encoding="utf-8") as fh:
            fh.write(text)

    def _create_synthetic_tm_dir(self, tm_dir: Path) -> None:
        players_csv = (
            "player_id,first_name,last_name,name,last_season,date_of_birth,sub_position,foot,"
            "contract_expiration_date,current_club_name,market_value_in_eur\n"
            "28003,Lionel,Messi,Lionel Messi,2025,1987-06-24 00:00:00,Right Winger,left,"
            "2025-12-31 00:00:00,Inter Miami CF,20000000\n"
            "59027,Roman,Bürki,Roman Bürki,2025,1990-11-14 00:00:00,Goalkeeper,right,"
            "2025-12-31 00:00:00,St. Louis CITY SC,1500000\n"
            "683840,,Pedri,Pedri,2025,2002-11-25 00:00:00,Central Midfield,right,"
            "2030-06-30 00:00:00,FC Barcelona,120000000\n"
            "999001,Alex,Silva,Alex Silva,2024,1999-03-10 00:00:00,Centre-Back,left,,"
            "FC Porto,5000000\n"
            "999002,Alex,Silva,Alex Silva,2024,1999-03-10 00:00:00,Right-Back,right,,"
            "SL Benfica,8000000\n"
            "999003,Zero,Value,Zero Value,2023,1995-01-01 00:00:00,,invalid,,"
            "Unknown FC,0\n"
        )
        valuations_csv = (
            "player_id,date,market_value_in_eur,current_club_name\n"
            "28003,2022-11-01,50000000,Paris Saint-Germain\n"
            "28003,2023-06-15,35000000,Paris Saint-Germain\n"
            "28003,2024-03-20,30000000,Inter Miami CF\n"
            "59027,2023-12-15,2000000,St. Louis CITY SC\n"
            "683840,2024-12-27,100000000,FC Barcelona\n"
            "999003,2023-10-01,0,Unknown FC\n"
        )
        self._write_gz(tm_dir / "players.csv.gz", players_csv)
        self._write_gz(tm_dir / "player_valuations.csv.gz", valuations_csv)

    def test_abbreviated_name_accent_folding_and_season_valuations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tm_dir = Path(tmp) / "_transfermarkt"
            self._create_synthetic_tm_dir(tm_dir)
            client = TransfermarktClient(data_dir=tm_dir, allow_download=False, offline=True)

            # Abbreviated name "L. Messi" + exact DOB -> latest valuation inside [2022-07-01, 2023-06-30]
            messi_2022 = client.lookup_player_season("L. Messi", "1987-06-24", "Paris Saint Germain", 2022)
            self.assertEqual(messi_2022["preferred_foot_identity"], "left")
            self.assertEqual(messi_2022["sub_position_identity"], "Right Winger")
            self.assertEqual(messi_2022["market_value_eur_market"], 35000000)
            self.assertEqual(messi_2022["contract_expiration_date_market"], "2025-12-31")

            # Season 2025 (>= last_season=2025, no valuation in [2025-07-01, 2026-06-30], >18m after 2024-03-20)
            # Falls back to players.csv.gz market_value_in_eur
            messi_2025 = client.lookup_player_season("L. Messi", "1987-06-24", "Inter Miami", 2025)
            self.assertEqual(messi_2025["market_value_eur_market"], 20000000)

            # Accent-folded abbreviated name "R. Bürki" + 18-month prior valuation fallback for season 2024
            # Window end is 2025-06-30; 18 months prior is 2023-12-30 -> 2023-12-15 is outside 18m -> None for 2024
            burki_2023 = client.lookup_player_season("R. Bürki", "1990-11-14", "St. Louis City", 2023)
            self.assertEqual(burki_2023["preferred_foot_identity"], "right")
            self.assertEqual(burki_2023["sub_position_identity"], "Goalkeeper")
            self.assertEqual(burki_2023["market_value_eur_market"], 2000000)

            # Single-token nickname match "Pedri"
            pedri_2024 = client.lookup_player_season("Pedri", "2002-11-25", "Barcelona", 2024)
            self.assertEqual(pedri_2024["sub_position_identity"], "Central Midfield")
            self.assertEqual(pedri_2024["market_value_eur_market"], 100000000)
            self.assertEqual(pedri_2024["contract_expiration_date_market"], "2030-06-30")

            # Same-DOB + same-name disambiguation via club overlap
            benfica_silva = client.lookup_player_season("A. Silva", "1999-03-10", "Benfica", 2024)
            self.assertEqual(benfica_silva["sub_position_identity"], "Right-Back")
            self.assertEqual(benfica_silva["preferred_foot_identity"], "right")

    def test_unmatched_zero_value_and_offline_missing_files_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tm_dir = Path(tmp) / "_transfermarkt"
            self._create_synthetic_tm_dir(tm_dir)
            client = TransfermarktClient(data_dir=tm_dir, allow_download=False, offline=True)

            # Unmatched player returns safe defaults
            missing = client.lookup_player_season("Nonexistent Player", "1991-02-02", "Some Club", 2024)
            self.assertEqual(
                missing,
                {
                    "preferred_foot_identity": "unknown",
                    "sub_position_identity": None,
                    "market_value_eur_market": None,
                    "contract_expiration_date_market": None,
                },
            )

            # Zero market value and invalid foot never produce 0 or invalid strings
            zero_val = client.lookup_player_season("Zero Value", "1995-01-01", "Unknown FC", 2023)
            self.assertEqual(zero_val["preferred_foot_identity"], "unknown")
            self.assertIsNone(zero_val["sub_position_identity"])
            self.assertIsNone(zero_val["market_value_eur_market"])
            self.assertIsNone(zero_val["contract_expiration_date_market"])

            # Offline client pointing to empty dir degrades gracefully
            empty_client = TransfermarktClient(data_dir=Path(tmp) / "missing_tm", allow_download=False, offline=True)
            res = empty_client.lookup_player_season("Pedri", "2002-11-25", "Barcelona", 2024)
            self.assertEqual(res, empty_market_record())


if __name__ == "__main__":
    unittest.main()
