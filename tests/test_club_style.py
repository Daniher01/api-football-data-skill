"""Unit tests for standings harvester and Silver/Gold club_season_style pipeline."""

from __future__ import annotations

import csv
import gzip
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from scripts.build_club_style import (
    GOLD_CLUB_STYLE_COLUMNS,
    SILVER_CLUB_STYLE_COLUMNS,
    build_club_style_datasets,
    build_gold_rows,
    classify_table_tier,
    extract_standings_from_payload,
    extract_team_statistics_from_payload,
    infer_style_tags,
)
from scripts.fetch_standings_harvest import (
    harvest_competition_standings,
    load_standings_config,
)


class FakeStandingsClient:
    """Minimal stub for ApiFootballClient.get_standings."""

    def __init__(self, payloads: dict[tuple[int, int], dict[str, Any]]) -> None:
        self.payloads = payloads
        self.calls: list[tuple[int, int]] = []

    def get_standings(self, league_id: int, season: int) -> dict[str, Any]:
        self.calls.append((league_id, season))
        return self.payloads[(league_id, season)]


def _make_team_stats_payload(
    *,
    team_id: int,
    team_name: str,
    league_id: int,
    league_name: str,
    season: int,
    played: int = 38,
    wins: int = 24,
    gf: int = 76,
    ga: int = 30,
    clean_sheet: int = 16,
    failed_to_score: int = 4,
    formation: str = "4-3-3",
    yellow_cards: int | None = 60,
    red_cards: int | None = 2,
) -> dict[str, Any]:
    cards_obj: dict[str, Any] = {
        "yellow": {"0-15": {"total": yellow_cards, "percentage": "100%"}},
        "red": {"76-90": {"total": red_cards, "percentage": "100%"}},
    }
    return {
        "get": "teams/statistics",
        "response": {
            "league": {"id": league_id, "name": league_name, "country": "Spain", "season": season},
            "team": {"id": team_id, "name": team_name},
            "fixtures": {
                "played": {"home": played // 2, "away": played - played // 2, "total": played},
                "wins": {"total": wins},
            },
            "goals": {
                "for": {"total": {"total": gf}},
                "against": {"total": {"total": ga}},
            },
            "clean_sheet": {"total": clean_sheet},
            "failed_to_score": {"total": failed_to_score},
            "lineups": [
                {"formation": "4-4-2", "played": 5},
                {"formation": formation, "played": 33},
            ],
            "cards": cards_obj,
        },
    }


def _make_silver_player_row(
    *,
    player_id: int,
    team_id: int,
    team_name: str,
    league_id: int,
    league_name: str,
    country: str,
    season: int,
    passes: int,
    key_passes: int,
    shots: int,
    dribbles: int,
    def_actions: int,
    fouls: int,
    team_elo: float = 1750.0,
    league_avg_elo: float = 1650.0,
) -> dict[str, Any]:
    return {
        "record_id_identity": f"{player_id}_{team_id}_{season}",
        "player_id_identity": player_id,
        "team_id_identity": team_id,
        "team_name_identity": team_name,
        "primary_league_id_identity": league_id,
        "primary_league_identity": league_name,
        "primary_league_country_identity": country,
        "season_identity": season,
        "passes_total_offensive": passes,
        "passes_key_offensive": key_passes,
        "shots_total_offensive": shots,
        "dribbles_success_offensive": dribbles,
        "defensive_actions_defensive": def_actions,
        "fouls_committed_defensive": fouls,
        "team_elo_elo": team_elo,
        "league_avg_elo_elo": league_avg_elo,
        "team_vs_league_elo_diff_elo": round(team_elo - league_avg_elo, 1),
        "primary_formation_club_context": "4-3-3",
        "matches_club_context": 38,
        "win_rate_pct_club_context": 50.0,
        "goals_for_pg_club_context": 1.5,
        "goals_against_pg_club_context": 1.2,
        "clean_sheet_pct_club_context": 30.0,
    }


class TestStandingsHarvester(unittest.TestCase):
    def test_harvest_standings_saves_and_skips_existing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            comp = {"id": 140, "name": "La Liga", "country": "Spain"}
            payload = {"results": 1, "response": [{"league": {"id": 140, "season": 2025, "standings": []}}]}
            client = FakeStandingsClient({(140, 2025): payload})

            first = harvest_competition_standings(client, raw_dir, comp, 2025)
            self.assertEqual(first["status"], "fetched")
            self.assertEqual(len(client.calls), 1)
            expected_path = raw_dir / "season=2025" / "league=140_la-liga" / "standings.json"
            self.assertTrue(expected_path.is_file())

            # Second run must skip without calling API
            second = harvest_competition_standings(client, raw_dir, comp, 2025)
            self.assertEqual(second["status"], "skipped")
            self.assertEqual(len(client.calls), 1)

    def test_load_standings_config_reads_active_season(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "competitions.json"
            cfg.write_text(
                json.dumps(
                    {
                        "active_season": 2026,
                        "default_last_n_seasons": 6,
                        "competitions": [{"id": 39, "name": "Premier League"}],
                    }
                ),
                encoding="utf-8",
            )
            last_n, active, comps = load_standings_config(cfg)
            self.assertEqual(last_n, 6)
            self.assertEqual(active, 2026)
            self.assertEqual(len(comps), 1)


class TestClubStyleExtraction(unittest.TestCase):
    def test_multi_group_standings_selects_main_table_row(self) -> None:
        payload = {
            "response": [
                {
                    "league": {
                        "id": 253,
                        "name": "Major League Soccer",
                        "country": "USA",
                        "season": 2025,
                        "standings": [
                            # Small knockout/half-season group (4 teams, 6 played)
                            [
                                {"rank": 2, "team": {"id": 9001, "name": "Inter Miami"}, "points": 10, "goalsDiff": 3, "all": {"played": 6}},
                                {"rank": 1, "team": {"id": 9002, "name": "Crew"}, "points": 12, "goalsDiff": 5, "all": {"played": 6}},
                                {"rank": 3, "team": {"id": 9003, "name": "Red Bulls"}, "points": 7, "goalsDiff": -1, "all": {"played": 6}},
                                {"rank": 4, "team": {"id": 9004, "name": "Toronto"}, "points": 4, "goalsDiff": -7, "all": {"played": 6}},
                            ],
                            # Full conference table (15 teams, 34 played)
                            [
                                {"rank": 1, "team": {"id": 9001, "name": "Inter Miami"}, "points": 74, "goalsDiff": 30, "all": {"played": 34}},
                                *[
                                    {"rank": r, "team": {"id": 9100 + r, "name": f"Club {r}"}, "points": 70 - r, "goalsDiff": 10 - r, "all": {"played": 34}}
                                    for r in range(2, 16)
                                ],
                            ],
                        ],
                    }
                }
            ]
        }
        extracted = extract_standings_from_payload(payload)
        miami = extracted[(9001, 253, 2025)]
        self.assertEqual(miami["league_rank"], 1)
        self.assertEqual(miami["points"], 74)
        self.assertEqual(miami["goal_diff"], 30)
        self.assertEqual(miami["standings_played"], 34)
        self.assertEqual(miami["total_teams_in_table"], 15)

    def test_classify_table_tier(self) -> None:
        self.assertEqual(classify_table_tier(1, 20), "title_contender")
        self.assertEqual(classify_table_tier(3, 20), "title_contender")
        self.assertEqual(classify_table_tier(4, 20), "upper_half")
        self.assertEqual(classify_table_tier(10, 20), "upper_half")
        self.assertEqual(classify_table_tier(11, 20), "lower_half")
        self.assertEqual(classify_table_tier(16, 20), "lower_half")
        self.assertEqual(classify_table_tier(17, 20), "relegation_zone")
        self.assertIsNone(classify_table_tier(None, 20))

    def test_team_statistics_extraction_and_null_cards(self) -> None:
        payload = _make_team_stats_payload(
            team_id=529,
            team_name="Barcelona",
            league_id=140,
            league_name="La Liga",
            season=2025,
            played=38,
            wins=31,
            gf=95,
            ga=38,
            clean_sheet=15,
            failed_to_score=1,
            formation="4-2-3-1",
            yellow_cards=63,
            red_cards=2,
        )
        parsed = extract_team_statistics_from_payload(payload)
        assert parsed is not None
        self.assertEqual(parsed["primary_formation"], "4-2-3-1")
        self.assertEqual(parsed["matches_played"], 38)
        self.assertEqual(parsed["win_rate_pct"], 81.58)
        self.assertEqual(parsed["goals_for_pg"], 2.5)
        self.assertEqual(parsed["goals_against_pg"], 1.0)
        self.assertEqual(parsed["clean_sheet_pct"], 39.47)
        self.assertEqual(parsed["failed_to_score_pct"], 2.63)
        self.assertEqual(parsed["cards_pg"], round(65 / 38, 2))

        untracked_cards_payload = _make_team_stats_payload(
            team_id=999,
            team_name="Untracked FC",
            league_id=396,
            league_name="Primera Division",
            season=2025,
            yellow_cards=None,
            red_cards=None,
        )
        parsed_untracked = extract_team_statistics_from_payload(untracked_cards_payload)
        assert parsed_untracked is not None
        self.assertIsNone(parsed_untracked["cards_pg"])


class TestClubStylePipelineAndGold(unittest.TestCase):
    def test_end_to_end_strict_nulls_percentiles_and_style_tags(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_dir = root / "raw"
            silver_players = root / "silver" / "player_season_club.csv"
            silver_out = root / "silver" / "club_season_style.csv"
            gold_out = root / "gold" / "club_season_style_gold.csv"

            # League 140 (tracked, 10 clubs -> league percentiles enabled)
            standings_entries: list[dict[str, Any]] = []
            player_rows: list[dict[str, Any]] = []
            for idx in range(1, 11):
                team_id = 100 + idx
                team_name = f"Club {idx}"
                standings_entries.append(
                    {
                        "rank": idx,
                        "team": {"id": team_id, "name": team_name},
                        "points": 90 - idx * 5,
                        "goalsDiff": 50 - idx * 6,
                        "all": {"played": 38},
                    }
                )
                ts_path = (
                    raw_dir
                    / "season=2025"
                    / "league=140_la-liga"
                    / f"club={team_id}_club-{idx}"
                    / "team_statistics.json"
                )
                ts_path.parent.mkdir(parents=True, exist_ok=True)
                # Club 1 concedes fewest goals (ga=20), scores most (gf=90)
                ts_path.write_text(
                    json.dumps(
                        _make_team_stats_payload(
                            team_id=team_id,
                            team_name=team_name,
                            league_id=140,
                            league_name="La Liga",
                            season=2025,
                            played=38,
                            wins=30 - idx,
                            gf=95 - idx * 5,
                            ga=18 + idx * 4,
                            clean_sheet=20 - idx,
                            failed_to_score=idx,
                        )
                    ),
                    encoding="utf-8",
                )
                # Two players per club; Club 1 has highest passes/shots/dribbles
                player_rows.append(
                    _make_silver_player_row(
                        player_id=idx * 10 + 1,
                        team_id=team_id,
                        team_name=team_name,
                        league_id=140,
                        league_name="La Liga",
                        country="Spain",
                        season=2025,
                        passes=(22000 - idx * 1500),
                        key_passes=(500 - idx * 30),
                        shots=(600 - idx * 40),
                        dribbles=(450 - idx * 35),
                        def_actions=(1000 + idx * 120),
                        fouls=(350 + idx * 40),
                    )
                )

            st_path = raw_dir / "season=2025" / "league=140_la-liga" / "standings.json"
            st_path.parent.mkdir(parents=True, exist_ok=True)
            st_path.write_text(
                json.dumps(
                    {
                        "response": [
                            {
                                "league": {
                                    "id": 140,
                                    "name": "La Liga",
                                    "country": "Spain",
                                    "season": 2025,
                                    "standings": [standings_entries],
                                }
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )

            # League 396 (untracked, 2 clubs -> all event sums are 0, must stay NULL, no league pctl)
            for idx in range(1, 3):
                team_id = 900 + idx
                player_rows.append(
                    _make_silver_player_row(
                        player_id=9000 + idx,
                        team_id=team_id,
                        team_name=f"Untracked {idx}",
                        league_id=396,
                        league_name="Primera Division",
                        country="Nicaragua",
                        season=2025,
                        passes=0,
                        key_passes=0,
                        shots=0,
                        dribbles=0,
                        def_actions=0,
                        fouls=0,
                    )
                )

            silver_players.parent.mkdir(parents=True, exist_ok=True)
            with silver_players.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=list(player_rows[0].keys()))
                writer.writeheader()
                writer.writerows(player_rows)

            summary = build_club_style_datasets(
                raw_dir=raw_dir,
                silver_players_path=silver_players,
                silver_out=silver_out,
                gold_out=gold_out,
                write_gzip=True,
            )

            self.assertEqual(summary.total_rows, 12)
            self.assertEqual(summary.silver_columns, 30)
            self.assertEqual(summary.gold_columns, 47)
            self.assertEqual(len(SILVER_CLUB_STYLE_COLUMNS), 30)
            self.assertEqual(len(GOLD_CLUB_STYLE_COLUMNS), 47)
            self.assertTrue((root / "silver" / "club_season_style.csv.gz").is_file())
            self.assertTrue((root / "gold" / "club_season_style_gold.csv.gz").is_file())

            with gzip.open(root / "gold" / "club_season_style_gold.csv.gz", "rt", encoding="utf-8") as handle:
                gold_rows = list(csv.DictReader(handle))

            by_id = {row["club_season_id"]: row for row in gold_rows}

            # Verify Club 1 (top team in La Liga)
            c1 = by_id["101_140_2025"]
            self.assertEqual(c1["league_rank"], "1")
            self.assertEqual(c1["points"], "85")
            self.assertEqual(c1["table_tier"], "title_contender")
            self.assertEqual(float(c1["passes_pg_pctl_league"]), 95.0)
            # Fewest goals conceded -> highest goals_against_inv_pg percentile!
            self.assertEqual(float(c1["goals_against_inv_pg_pctl_league"]), 95.0)
            tags_c1 = [t.strip() for t in c1["style_tags"].split(";") if t.strip()]
            self.assertIn("Dominio asociativo", tags_c1)
            self.assertIn("Alto volumen ofensivo", tags_c1)
            self.assertIn("Desequilibrio 1v1", tags_c1)
            self.assertIn("Solidez defensiva", tags_c1)
            self.assertLessEqual(len(tags_c1), 4)

            # Verify Club 10 (lowest passes, highest defensive actions & fouls)
            c10 = by_id["110_140_2025"]
            self.assertEqual(c10["table_tier"], "relegation_zone")
            self.assertEqual(float(c10["passes_pg_pctl_league"]), 5.0)
            tags_c10 = [t.strip() for t in c10["style_tags"].split(";") if t.strip()]
            self.assertIn("Juego directo", tags_c10)
            self.assertIn("Alta presión defensiva", tags_c10)
            self.assertIn("Juego físico", tags_c10)

            # Verify untracked club has NULL (empty string in CSV) for all 6 event metrics & league pctls
            u1 = by_id["901_396_2025"]
            for col in (
                "passes_pg",
                "key_passes_pg",
                "shots_pg",
                "dribbles_success_pg",
                "defensive_actions_pg",
                "fouls_committed_pg",
                "passes_pg_pctl_league",
            ):
                self.assertEqual(u1[col], "", f"Expected NULL for untracked column {col}")
            self.assertEqual(u1["style_tags"], "")

    def test_infer_style_tags_caps_at_four(self) -> None:
        row = {
            "passes_pg_pctl_league": 98.0,
            "shots_pg_pctl_league": 96.0,
            "dribbles_success_pg_pctl_league": 92.0,
            "goals_against_inv_pg_pctl_league": 90.0,
            "defensive_actions_pg_pctl_league": 80.0,
            "fouls_committed_pg_pctl_league": 76.0,
        }
        tags = infer_style_tags(row).split("; ")
        self.assertEqual(len(tags), 4)
        self.assertEqual(
            tags,
            [
                "Dominio asociativo",
                "Alto volumen ofensivo",
                "Desequilibrio 1v1",
                "Solidez defensiva",
            ],
        )

    def test_build_gold_rows_requires_min_eight_non_null_for_league_pctl(self) -> None:
        silver_rows = [
            {
                "club_season_id": f"{i}_140_2025",
                "team_id": i,
                "league_id": 140,
                "season": 2025,
                "league_clubs_count": 10,
                "passes_pg": float(400 + i * 10) if i <= 7 else None,
                "key_passes_pg": None,
                "shots_pg": None,
                "dribbles_success_pg": None,
                "defensive_actions_pg": None,
                "fouls_committed_pg": None,
                "goals_for_pg": 1.5,
                "goals_against_pg": 1.2,
            }
            for i in range(1, 11)
        ]
        gold = build_gold_rows(silver_rows)
        # Only 7 non-null passes_pg -> _pctl_league must be None, _pctl_global still computed
        self.assertIsNone(gold[0]["passes_pg_pctl_league"])
        self.assertIsNotNone(gold[0]["passes_pg_pctl_global"])
        # All 10 have goals_for_pg -> _pctl_league computed
        self.assertIsNotNone(gold[0]["goals_for_pg_pctl_league"])


if __name__ == "__main__":
    unittest.main()
