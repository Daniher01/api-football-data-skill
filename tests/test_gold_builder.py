"""Unit tests for the 102-column Silver/Gold schema and offline build_gold_lake.py consolidator."""

from __future__ import annotations

import csv
import gzip
import json
import re
import tempfile
import unittest
from pathlib import Path

from scripts.aggregator import BY_SEASON_COLUMNS
from scripts.build_gold_lake import build_gold_lake, main as build_gold_main
from scripts.sofascore_advanced import ADVANCED_SILVER_COLUMNS


PROJECT_ROOT = Path(__file__).resolve().parent.parent
SILVER_DICTIONARY_PATH = PROJECT_ROOT / "docs" / "SILVER.md"
COMPETITIONS_CONFIG_PATH = PROJECT_ROOT / "config" / "competitions.json"


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def _make_player_entry(
    *,
    player_id: int,
    name: str,
    birth_date: str,
    nationality: str,
    stats: list[dict],
) -> dict:
    return {
        "player": {
            "id": player_id,
            "name": name,
            "birth": {"date": birth_date},
            "nationality": nationality,
        },
        "statistics": stats,
    }


def _make_stat(
    *,
    team_id: int,
    team_name: str,
    league_id: int,
    league_name: str,
    league_country: str,
    season: int,
    appearances: int,
    lineups: int,
    minutes: int,
    rating: str | None,
    bench: int | None = None,
    goals: int = 0,
    assists: int = 0,
    yellow: int = 0,
) -> dict:
    bench_val = bench if bench is not None else max(0, appearances - lineups)
    return {
        "team": {"id": team_id, "name": team_name},
        "league": {
            "id": league_id,
            "name": league_name,
            "country": league_country,
            "season": season,
        },
        "games": {
            "appearences": appearances,
            "lineups": lineups,
            "minutes": minutes,
            "position": "Midfielder",
            "rating": rating,
            "captain": False,
        },
        "substitutes": {"in": max(0, appearances - lineups), "out": 2, "bench": bench_val},
        "shots": {"total": goals * 4, "on": goals * 2},
        "goals": {"total": goals, "assists": assists, "conceded": 0, "saves": None},
        "passes": {"total": minutes // 2, "key": assists * 3},
        "tackles": {"total": 10, "blocks": 2, "interceptions": 5},
        "duels": {"total": 40, "won": 24},
        "dribbles": {"attempts": 10, "success": 6, "past": 4},
        "fouls": {"drawn": 8, "committed": 5},
        "cards": {"yellow": yellow, "yellowred": 0, "red": 0},
        "penalty": {"won": 0, "commited": 0, "scored": 0, "missed": 0, "saved": 0},
    }


def _sample_team_stats(played: int, wins: int, gf: int, ga: int, formation: str = "4-3-3") -> dict:
    return {
        "lineups": [{"formation": formation, "played": played}],
        "fixtures": {
            "played": {"total": played},
            "wins": {"total": wins},
        },
        "goals": {
            "for": {"total": {"total": gf}},
            "against": {"total": {"total": ga}},
        },
        "clean_sheet": {"total": played // 2},
        "cards": {
            "yellow": {"0-15": {"total": 20}, "76-90": {"total": 18}},
            "red": {"76-90": {"total": 2}},
        },
    }


class TestGoldSchemaAndConfig(unittest.TestCase):
    def test_exact_102_column_schema_matches_data_dictionary(self) -> None:
        text = SILVER_DICTIONARY_PATH.read_text(encoding="utf-8")
        dict_columns = re.findall(r"^\|\s*`([a-z0-9_]+)`\s*\|", text, flags=re.MULTILINE)

        self.assertEqual(len(dict_columns), 102)
        self.assertEqual(len(BY_SEASON_COLUMNS), 102)
        self.assertEqual(BY_SEASON_COLUMNS, dict_columns)

        # Verify exact positions of identity & market columns and absence of activity_status_identity
        self.assertEqual(BY_SEASON_COLUMNS[0], "record_id_identity")
        self.assertEqual(BY_SEASON_COLUMNS[1], "record_label_identity")
        self.assertEqual(BY_SEASON_COLUMNS[2], "player_id_identity")
        idx_pos = BY_SEASON_COLUMNS.index("position_identity")
        self.assertEqual(BY_SEASON_COLUMNS[idx_pos + 1], "sub_position_identity")
        self.assertEqual(BY_SEASON_COLUMNS[idx_pos + 2], "preferred_foot_identity")
        idx_current = BY_SEASON_COLUMNS.index("is_current_season_identity")
        self.assertEqual(BY_SEASON_COLUMNS[idx_current + 1], "last_season_seen_identity")
        idx_league = BY_SEASON_COLUMNS.index("primary_league_identity")
        self.assertEqual(BY_SEASON_COLUMNS[idx_league + 1], "primary_league_id_identity")
        self.assertEqual(BY_SEASON_COLUMNS[idx_league + 2], "primary_league_country_identity")
        self.assertEqual(BY_SEASON_COLUMNS[-2], "market_value_eur_market")
        self.assertEqual(BY_SEASON_COLUMNS[-1], "contract_expiration_date_market")
        self.assertNotIn("activity_status_identity", BY_SEASON_COLUMNS)

    def test_competitions_config_active_season_metadata(self) -> None:
        cfg = json.loads(COMPETITIONS_CONFIG_PATH.read_text(encoding="utf-8"))
        self.assertEqual(cfg["active_season"], 2026)
        self.assertEqual(cfg["active_season_label"], "2026-2027")
        self.assertEqual(cfg["default_last_n_seasons"], 6)
        self.assertEqual(len(cfg["competitions"]), 71)


class TestBuildGoldLake(unittest.TestCase):
    def _create_synthetic_bronze(self, raw_dir: Path, elo_cache_dir: Path) -> None:
        # Active player (ID 100): plays 2025 (La Liga) and 2026 (La Liga + UCL) for Barcelona (529)
        p100_2025_liga = _make_player_entry(
            player_id=100,
            name="Pedri",
            birth_date="2002-11-25",
            nationality="Spain",
            stats=[
                _make_stat(
                    team_id=529,
                    team_name="Barcelona",
                    league_id=140,
                    league_name="La Liga",
                    league_country="Spain",
                    season=2025,
                    appearances=30,
                    lineups=28,
                    minutes=2500,
                    rating="7.40",
                    goals=6,
                    assists=8,
                    yellow=4,
                )
            ],
        )
        _write_json(
            raw_dir / "season=2025" / "league=140_la-liga" / "players_pages" / "page_001.json",
            {"response": [p100_2025_liga]},
        )

        p100_2026_liga = _make_player_entry(
            player_id=100,
            name="Pedri",
            birth_date="2002-11-25",
            nationality="Spain",
            stats=[
                _make_stat(
                    team_id=529,
                    team_name="Barcelona",
                    league_id=140,
                    league_name="La Liga",
                    league_country="Spain",
                    season=2026,
                    appearances=20,
                    lineups=20,
                    minutes=1800,
                    rating="7.60",
                    goals=5,
                    assists=7,
                    yellow=2,
                )
            ],
        )
        _write_json(
            raw_dir / "season=2026" / "league=140_la-liga" / "players_pages" / "page_001.json",
            {"response": [p100_2026_liga]},
        )

        # Same player in UCL 2026 (should merge into the SAME player-club-season row)
        p100_2026_ucl = _make_player_entry(
            player_id=100,
            name="Pedri",
            birth_date="2002-11-25",
            nationality="Spain",
            stats=[
                _make_stat(
                    team_id=529,
                    team_name="Barcelona",
                    league_id=2,
                    league_name="UEFA Champions League",
                    league_country="World",
                    season=2026,
                    appearances=10,
                    lineups=9,
                    minutes=900,
                    rating="8.20",
                    goals=3,
                    assists=2,
                    yellow=1,
                )
            ],
        )
        _write_json(
            raw_dir / "season=2026" / "league=2_uefa-champions-league" / "players_pages" / "page_001.json",
            {"response": [p100_2026_ucl]},
        )

        # Duplicate La Liga 2026 record stored as an individual player stats.json (must NOT double-count!)
        _write_json(
            raw_dir
            / "season=2026"
            / "league=140_la-liga"
            / "club=529_barcelona"
            / "players"
            / "100_pedri"
            / "stats.json",
            {"response": [p100_2026_liga]},
        )

        # Retired/inactive player (ID 200): last seen in 2023
        p200_2023_liga = _make_player_entry(
            player_id=200,
            name="Veteran Player",
            birth_date="1988-05-10",
            nationality="Spain",
            stats=[
                _make_stat(
                    team_id=541,
                    team_name="Real Madrid",
                    league_id=140,
                    league_name="La Liga",
                    league_country="Spain",
                    season=2023,
                    appearances=25,
                    lineups=20,
                    minutes=1800,
                    rating="7.10",
                    goals=2,
                    assists=5,
                    yellow=3,
                )
            ],
        )
        _write_json(
            raw_dir / "season=2023" / "league=140_la-liga" / "players_pages" / "page_001.json",
            {"response": [p200_2023_liga]},
        )

        # Zero-minute / zero-appearance player (ID 300): only seen on bench in 2022
        p300_2022_buli = _make_player_entry(
            player_id=300,
            name="L. Unbehaun",
            birth_date="2001-02-27",
            nationality="Germany",
            stats=[
                _make_stat(
                    team_id=165,
                    team_name="Borussia Dortmund",
                    league_id=78,
                    league_name="Bundesliga",
                    league_country="Germany",
                    season=2022,
                    appearances=0,
                    lineups=0,
                    minutes=0,
                    rating=None,
                    bench=5,
                    goals=0,
                    assists=0,
                    yellow=0,
                )
            ],
        )
        _write_json(
            raw_dir / "season=2022" / "league=78_bundesliga" / "players_pages" / "page_001.json",
            {"response": [p300_2022_buli]},
        )

        # Injuries for 2026 (including a duplicate fixture_id=9001 across La Liga and UCL)
        _write_json(
            raw_dir / "season=2026" / "league=140_la-liga" / "injuries.json",
            {
                "response": [
                    {
                        "player": {"id": 100, "type": "Missing Fixture", "reason": "Hamstring Injury"},
                        "team": {"id": 529},
                        "fixture": {"id": 9001, "date": "2026-10-05T19:00:00+00:00"},
                        "league": {"id": 140, "season": 2026},
                    },
                    {
                        "player": {"id": 100, "type": "Missing Fixture", "reason": "Yellow Cards"},
                        "team": {"id": 529},
                        "fixture": {"id": 9002, "date": "2026-11-12T19:00:00+00:00"},
                        "league": {"id": 140, "season": 2026},
                    },
                ]
            },
        )
        _write_json(
            raw_dir / "season=2026" / "league=2_uefa-champions-league" / "injuries.json",
            {
                "response": [
                    {
                        # Duplicate fixture_id=9001 -> must be deduplicated
                        "player": {"id": 100, "type": "Missing Fixture", "reason": "Hamstring Injury"},
                        "team": {"id": 529},
                        "fixture": {"id": 9001, "date": "2026-10-05T19:00:00+00:00"},
                        "league": {"id": 2, "season": 2026},
                    },
                ]
            },
        )

        # Team statistics for Barcelona 2026 in La Liga (primary) and UCL (secondary)
        _write_json(
            raw_dir / "season=2026" / "league=140_la-liga" / "club=529_barcelona" / "team_statistics.json",
            {"response": _sample_team_stats(played=25, wins=20, gf=50, ga=15, formation="4-2-3-1")},
        )
        _write_json(
            raw_dir
            / "season=2026"
            / "league=2_uefa-champions-league"
            / "club=529_barcelona"
            / "team_statistics.json",
            {"response": _sample_team_stats(played=10, wins=8, gf=22, ga=8, formation="4-3-3")},
        )

        # Offline ClubElo cached snapshots for 2023 (2024-01-15) and 2026 (2027-01-15)
        elo_cache_dir.mkdir(parents=True, exist_ok=True)
        snapshot_csv = (
            "Rank,Club,Country,Level,Elo,From,To\n"
            "1,Real Madrid,ESP,1,1950.0,2024-01-01,2024-01-31\n"
            "2,Barcelona,ESP,1,1900.0,2024-01-01,2024-01-31\n"
            "10,Sevilla,ESP,1,1700.0,2024-01-01,2024-01-31\n"
        )
        (elo_cache_dir / "2024-01-15.csv").write_text(snapshot_csv, encoding="utf-8")
        (elo_cache_dir / "2027-01-15.csv").write_text(snapshot_csv, encoding="utf-8")

        # Offline Transfermarkt synthetic Bronze dataset (Pedri + L. Unbehaun matched; Veteran Player unmatched)
        tm_dir = raw_dir / "_transfermarkt"
        tm_dir.mkdir(parents=True, exist_ok=True)
        tm_players = (
            "player_id,first_name,last_name,name,last_season,date_of_birth,sub_position,foot,"
            "contract_expiration_date,current_club_name,market_value_in_eur\n"
            "683840,,Pedri,Pedri,2025,2002-11-25 00:00:00,Central Midfield,right,"
            "2030-06-30 00:00:00,FC Barcelona,120000000\n"
            "406640,Luca,Unbehaun,Luca Unbehaun,2023,2001-02-27 00:00:00,Goalkeeper,right,"
            "2026-06-30 00:00:00,Borussia Dortmund,500000\n"
        )
        tm_valuations = (
            "player_id,date,market_value_in_eur,current_club_name\n"
            "683840,2025-12-20,110000000,FC Barcelona\n"
            "406640,2022-11-09,600000,Borussia Dortmund\n"
        )
        with gzip.open(tm_dir / "players.csv.gz", "wt", encoding="utf-8") as fh:
            fh.write(tm_players)
        with gzip.open(tm_dir / "player_valuations.csv.gz", "wt", encoding="utf-8") as fh:
            fh.write(tm_valuations)

    def test_multi_league_multi_season_deduplication_and_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_dir = root / "raw"
            elo_cache_dir = root / "clubelo_cache"
            out_file = root / "gold" / "player_season_club.csv"

            self._create_synthetic_bronze(raw_dir, elo_cache_dir)

            summary = build_gold_lake(
                raw_dir=raw_dir,
                out_file=out_file,
                config_path=COMPETITIONS_CONFIG_PATH,
                elo_cache_dir=elo_cache_dir,
            )

            # 4 player-club-season rows: (100, 529, 2025), (100, 529, 2026), (200, 541, 2023), (300, 165, 2022)
            self.assertEqual(summary.total_rows, 4)
            self.assertEqual(summary.unique_players, 3)
            self.assertEqual(summary.in_current_season_players, 1)
            self.assertEqual(summary.in_current_season_rows, 1)
            self.assertEqual(summary.seasons_covered, [2022, 2023, 2025, 2026])
            # 2 of 4 rows have Elo snapshots cached (2023 and 2026; 2022 and 2025 not cached)
            self.assertEqual(summary.elo_matched_rows, 2)
            self.assertAlmostEqual(summary.elo_match_rate_pct, 50.0, places=2)
            # 3 of 4 rows match Transfermarkt (Pedri 2025 & 2026, L. Unbehaun 2022; Veteran Player unmatched)
            self.assertEqual(summary.tm_matched_rows, 3)
            self.assertAlmostEqual(summary.tm_match_rate_pct, 75.0, places=2)

            # Verify no leftover .tmp files
            tmp_files = list(out_file.parent.glob("*.tmp"))
            self.assertEqual(tmp_files, [])

            with out_file.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(
                    reader.fieldnames,
                    list(BY_SEASON_COLUMNS) + list(ADVANCED_SILVER_COLUMNS),
                )
                rows = {row["record_id_identity"]: row for row in reader}

            self.assertEqual(
                set(rows.keys()),
                {"100_529_2025", "100_529_2026", "200_541_2023", "300_165_2022"},
            )

            # Check current-season player in 2026 (La Liga + UCL merged, duplicate stats.json ignored)
            r_2026 = rows["100_529_2026"]
            self.assertEqual(r_2026["record_label_identity"], "Pedri | Barcelona | 2026")
            self.assertEqual(r_2026["is_current_season_identity"], "True")
            self.assertEqual(r_2026["last_season_seen_identity"], "2026")
            self.assertNotIn("activity_status_identity", r_2026)
            self.assertEqual(r_2026["primary_league_identity"], "La Liga")
            self.assertEqual(r_2026["primary_league_id_identity"], "140")
            self.assertEqual(r_2026["primary_league_country_identity"], "Spain")
            self.assertEqual(r_2026["competitions_count_identity"], "2")
            # Appearances = 20 (Liga) + 10 (UCL) = 30 (NOT 50 from duplicate stats.json!)
            self.assertEqual(r_2026["appearances_participation"], "30")
            self.assertEqual(r_2026["minutes_participation"], "2700")
            # Weighted rating: (7.60*1800 + 8.20*900) / 2700 = 7.800
            self.assertEqual(r_2026["rating_weighted_participation"], "7.8")
            # Goals = 5 + 3 = 8, Assists = 7 + 2 = 9
            self.assertEqual(r_2026["goals_offensive"], "8")
            self.assertEqual(r_2026["assists_offensive"], "9")
            # Deduplicated injuries: 1 injury (fixture 9001 once), 1 suspension (fixture 9002)
            self.assertEqual(r_2026["injury_fixtures_missed_availability"], "1")
            self.assertEqual(r_2026["injury_episodes_availability"], "1")
            self.assertEqual(r_2026["suspension_fixtures_missed_availability"], "1")
            # Availability: 30 / (30 + 2) * 100 = 93.75
            self.assertEqual(r_2026["availability_rate_pct_availability"], "93.75")
            # Team context scoped to primary league (La Liga: 4-2-3-1, 25 played, 50 GF)
            self.assertEqual(r_2026["primary_formation_club_context"], "4-2-3-1")
            self.assertEqual(r_2026["matches_club_context"], "25")
            # Goal share scoped to La Liga only: 5 / 50 * 100 = 10.0%
            self.assertEqual(r_2026["goal_share_pct_club_share"], "10.0")
            # Offline ClubElo matched
            self.assertEqual(r_2026["team_elo_elo"], "1900.0")
            self.assertEqual(r_2026["league_avg_elo_elo"], "1850.0")
            self.assertEqual(r_2026["team_vs_league_elo_diff_elo"], "50.0")
            # Offline Transfermarkt matched (Pedri 2026: falls back to players.csv.gz 120M since 2025-12-20 > 18m before 2027-06-30)
            self.assertEqual(r_2026["sub_position_identity"], "Central Midfield")
            self.assertEqual(r_2026["preferred_foot_identity"], "right")
            self.assertEqual(r_2026["market_value_eur_market"], "120000000")
            self.assertEqual(r_2026["contract_expiration_date_market"], "2030-06-30")

            # Check player 100's prior season (2025): not current season, global last_season_seen is 2026
            r_2025 = rows["100_529_2025"]
            self.assertEqual(r_2025["record_label_identity"], "Pedri | Barcelona | 2025")
            self.assertEqual(r_2025["is_current_season_identity"], "False")
            self.assertEqual(r_2025["last_season_seen_identity"], "2026")
            self.assertEqual(r_2025["market_value_eur_market"], "110000000")

            # Check player 200 (last seen 2023) - unmatched in Transfermarkt -> safe defaults
            r_2023 = rows["200_541_2023"]
            self.assertEqual(r_2023["record_label_identity"], "Veteran Player | Real Madrid | 2023")
            self.assertEqual(r_2023["is_current_season_identity"], "False")
            self.assertEqual(r_2023["last_season_seen_identity"], "2023")
            self.assertEqual(r_2023["team_elo_elo"], "1950.0")
            self.assertEqual(r_2023["preferred_foot_identity"], "unknown")
            self.assertEqual(r_2023["sub_position_identity"], "")
            self.assertEqual(r_2023["market_value_eur_market"], "")
            self.assertEqual(r_2023["contract_expiration_date_market"], "")

            # Check 0-minute / 0-appearance player (ID 300): kept in Gold with abbreviated TM match ("L. Unbehaun")
            r_2022 = rows["300_165_2022"]
            self.assertEqual(r_2022["record_label_identity"], "L. Unbehaun | Borussia Dortmund | 2022")
            self.assertEqual(r_2022["is_current_season_identity"], "False")
            self.assertEqual(r_2022["last_season_seen_identity"], "2022")
            self.assertEqual(r_2022["appearances_participation"], "0")
            self.assertEqual(r_2022["minutes_participation"], "0")
            self.assertEqual(r_2022["sub_position_identity"], "Goalkeeper")
            self.assertEqual(r_2022["preferred_foot_identity"], "right")
            self.assertEqual(r_2022["market_value_eur_market"], "600000")

    def test_cli_entrypoint_with_active_season_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_dir = root / "raw"
            elo_cache_dir = root / "clubelo_cache"
            out_file = root / "gold" / "player_season_club.csv"
            self._create_synthetic_bronze(raw_dir, elo_cache_dir)

            rc = build_gold_main(
                [
                    "--raw-dir",
                    str(raw_dir),
                    "--out-file",
                    str(out_file),
                    "--config",
                    str(COMPETITIONS_CONFIG_PATH),
                    "--active-season",
                    "2023",
                    "--skip-elo",
                ]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(out_file.is_file())

            with out_file.open("r", encoding="utf-8", newline="") as fh:
                rows = {row["record_id_identity"]: row for row in csv.DictReader(fh)}

            # With active_season=2023, ONLY season 2023 has is_current_season_identity == True
            self.assertEqual(rows["200_541_2023"]["is_current_season_identity"], "True")
            self.assertEqual(rows["100_529_2026"]["is_current_season_identity"], "False")
            self.assertEqual(rows["300_165_2022"]["last_season_seen_identity"], "2022")
            self.assertEqual(rows["200_541_2023"]["team_elo_elo"], "")


if __name__ == "__main__":
    unittest.main()
