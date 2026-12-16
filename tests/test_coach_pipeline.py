"""Unit tests for the /fixtures?ids=... batch harvester and offline coach Silver builder."""

from __future__ import annotations

import csv
import gzip
import json
import math
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts import build_coach_silver, fetch_fixtures_harvest
from scripts.client import (
    ApiFootballClient,
    CircuitBreakerOpenError,
    PlanRestrictionError,
)
from scripts.clubelo import ClubEloClient


def _write_test_config(
    path: Path,
    competitions: list[dict],
    *,
    active_season: int = 2025,
    default_last_n: int = 4,
) -> Path:
    path.write_text(
        json.dumps(
            {
                "active_season": active_season,
                "default_last_n_seasons": default_last_n,
                "competitions": competitions,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return path


def _make_league_fixtures_payload(
    league_id: int,
    season: int,
    finished_ids: list[int],
    unfinished_ids: list[int] | None = None,
) -> dict:
    response = []
    for idx, fid in enumerate(finished_ids):
        status = ("FT", "AET", "PEN")[idx % 3]
        response.append(
            {
                "fixture": {"id": fid, "status": {"short": status}},
                "league": {"id": league_id, "season": season},
            }
        )
    for fid in unfinished_ids or []:
        response.append(
            {
                "fixture": {"id": fid, "status": {"short": "NS"}},
                "league": {"id": league_id, "season": season},
            }
        )
    return {
        "get": "fixtures",
        "parameters": {"league": str(league_id), "season": str(season)},
        "errors": [],
        "results": len(response),
        "response": response,
    }


def _make_fixture_detail(
    fixture_id: int,
    *,
    season: int = 2024,
    league_id: int = 39,
    league_name: str = "Premier League",
    league_country: str = "England",
    match_date: str = "2024-09-15T15:00:00+00:00",
    status: str = "FT",
    home_id: int = 50,
    home_name: str = "Manchester City",
    away_id: int = 42,
    away_name: str = "Arsenal",
    goals_home: int = 2,
    goals_away: int = 1,
    home_coach: dict | None = None,
    away_coach: dict | None = None,
    home_formation: str = "4-2-3-1",
    away_formation: str = "4-3-3",
    home_stats: dict[str, object] | None = None,
    away_stats: dict[str, object] | None = None,
) -> dict:
    def _stats_list(stats_map: dict[str, object] | None) -> list[dict]:
        if not stats_map:
            return []
        return [{"type": k, "value": v} for k, v in stats_map.items()]

    lineups = []
    if home_coach is not None:
        lineups.append(
            {
                "team": {"id": home_id, "name": home_name},
                "coach": home_coach,
                "formation": home_formation,
            }
        )
    if away_coach is not None:
        lineups.append(
            {
                "team": {"id": away_id, "name": away_name},
                "coach": away_coach,
                "formation": away_formation,
            }
        )

    statistics = []
    if home_stats is not None:
        statistics.append({"team": {"id": home_id, "name": home_name}, "statistics": _stats_list(home_stats)})
    if away_stats is not None:
        statistics.append({"team": {"id": away_id, "name": away_name}, "statistics": _stats_list(away_stats)})

    return {
        "fixture": {
            "id": fixture_id,
            "date": match_date,
            "status": {"short": status},
        },
        "league": {
            "id": league_id,
            "name": league_name,
            "country": league_country,
            "season": season,
        },
        "teams": {
            "home": {"id": home_id, "name": home_name},
            "away": {"id": away_id, "name": away_name},
        },
        "goals": {"home": goals_home, "away": goals_away},
        "lineups": lineups,
        "statistics": statistics,
    }


def _reference_poisson_xpts(xg_for: float, xg_against: float) -> float:
    p_f = [math.exp(-xg_for) * (xg_for ** k) / math.factorial(k) for k in range(11)]
    p_a = [math.exp(-xg_against) * (xg_against ** k) / math.factorial(k) for k in range(11)]
    p_win = sum(p_f[i] * p_a[j] for i in range(11) for j in range(i))
    p_draw = sum(p_f[i] * p_a[i] for i in range(11))
    return 3.0 * p_win + p_draw


class TestFixturesBatchHarvester(unittest.TestCase):
    def test_20_id_batching_and_complete_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_fixtures"
            config_path = _write_test_config(
                tmp_path / "competitions.json",
                [{"id": 39, "name": "Premier League", "country": "England", "type": "League", "tier": "top_5_europe"}],
            )
            finished_ids = list(range(1001, 1046))  # 45 finished -> 20 + 20 + 5
            unfinished_ids = [2001, 2002, 2003]
            calls: list[tuple[str, object]] = []

            def fake_get(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                if "ids" in params:
                    ids_str = str(params["ids"])
                    batch_ids = [int(x) for x in ids_str.split("-")]
                    calls.append(("batch", batch_ids))
                    return {
                        "get": "fixtures",
                        "parameters": {"ids": ids_str},
                        "errors": [],
                        "results": len(batch_ids),
                        "response": [{"fixture": {"id": fid, "status": {"short": "FT"}}} for fid in batch_ids],
                    }
                calls.append(("league", (params.get("league"), params.get("season"))))
                return _make_league_fixtures_payload(39, 2024, finished_ids, unfinished_ids)

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get),
                mock.patch.object(fetch_fixtures_harvest, "load_api_key", return_value="test-key"),
            ):
                rc1 = fetch_fixtures_harvest.main(
                    [
                        "--config",
                        str(config_path),
                        "--raw-fixtures-dir",
                        str(raw_dir),
                        "--seasons",
                        "2024",
                        "--batch-size",
                        "20",
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc1, 0)
                self.assertEqual(len(calls), 4)  # 1 league list + 3 batches
                self.assertEqual(calls[0], ("league", (39, 2024)))
                self.assertEqual([len(c[1]) for c in calls[1:]], [20, 20, 5])

                league_dir = raw_dir / "season=2024" / "league=39_premier-league"
                ids_doc = json.loads((league_dir / "fixture_ids.json").read_text(encoding="utf-8"))
                self.assertEqual(ids_doc["finished_count"], 45)
                self.assertEqual(ids_doc["total_fixtures"], 48)
                self.assertEqual(ids_doc["fixture_ids"], finished_ids)
                self.assertTrue((league_dir / "batch_001.json").is_file())
                self.assertTrue((league_dir / "batch_002.json").is_file())
                self.assertTrue((league_dir / "batch_003.json").is_file())
                marker = json.loads((league_dir / "_complete.json").read_text(encoding="utf-8"))
                self.assertEqual(marker["batches_total"], 3)
                self.assertEqual(marker["finished_fixtures"], 45)

                # Second run must skip immediately with 0 API calls
                calls.clear()
                rc2 = fetch_fixtures_harvest.main(
                    [
                        "--config",
                        str(config_path),
                        "--raw-fixtures-dir",
                        str(raw_dir),
                        "--seasons",
                        "2024",
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(calls, [])

    def test_resume_on_partial_batches_and_circuit_breaker_exit_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_fixtures"
            config_path = _write_test_config(
                tmp_path / "competitions.json",
                [{"id": 140, "name": "La Liga", "country": "Spain", "type": "League", "tier": "top_5_europe"}],
            )
            finished_ids = list(range(5001, 5046))  # 45 IDs -> 3 batches (20, 20, 5)
            league_dir = raw_dir / "season=2024" / "league=140_la-liga"

            # First run: succeeds on fixture_ids + batch_001, trips circuit breaker on batch_002
            run1_calls: list[str] = []

            def fake_get_run1(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                if "ids" not in params:
                    run1_calls.append("league")
                    return _make_league_fixtures_payload(140, 2024, finished_ids)
                ids_str = str(params["ids"])
                run1_calls.append(f"batch:{ids_str.split('-')[0]}")
                if len(run1_calls) == 3:  # batch_002
                    raise CircuitBreakerOpenError("Daily quota safety margin reached.")
                batch_ids = [int(x) for x in ids_str.split("-")]
                return {"errors": [], "results": len(batch_ids), "response": []}

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_run1),
                mock.patch.object(fetch_fixtures_harvest, "load_api_key", return_value="test-key"),
            ):
                rc1 = fetch_fixtures_harvest.main(
                    [
                        "--config",
                        str(config_path),
                        "--raw-fixtures-dir",
                        str(raw_dir),
                        "--seasons",
                        "2024",
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc1, 0)
                self.assertTrue((league_dir / "fixture_ids.json").is_file())
                self.assertTrue((league_dir / "batch_001.json").is_file())
                self.assertFalse((league_dir / "batch_002.json").exists())
                self.assertFalse((league_dir / "_complete.json").exists())

            # Second run: resumes from batch_002 and batch_003 only (skips fixture_ids + batch_001)
            run2_calls: list[list[int]] = []

            def fake_get_run2(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                self.assertIn("ids", params)
                batch_ids = [int(x) for x in str(params["ids"]).split("-")]
                run2_calls.append(batch_ids)
                return {"errors": [], "results": len(batch_ids), "response": []}

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_run2),
                mock.patch.object(fetch_fixtures_harvest, "load_api_key", return_value="test-key"),
            ):
                rc2 = fetch_fixtures_harvest.main(
                    [
                        "--config",
                        str(config_path),
                        "--raw-fixtures-dir",
                        str(raw_dir),
                        "--seasons",
                        "2024",
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(len(run2_calls), 2)
                self.assertEqual(run2_calls[0], list(range(5021, 5041)))
                self.assertEqual(run2_calls[1], list(range(5041, 5046)))
                self.assertTrue((league_dir / "batch_002.json").is_file())
                self.assertTrue((league_dir / "batch_003.json").is_file())
                self.assertTrue((league_dir / "_complete.json").is_file())

    def test_plan_restriction_continues_and_max_requests_pauses_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_fixtures"
            config_path = _write_test_config(
                tmp_path / "competitions.json",
                [
                    {"id": 39, "name": "Premier League", "country": "England", "type": "League", "tier": "top_5_europe"},
                    {"id": 140, "name": "La Liga", "country": "Spain", "type": "League", "tier": "top_5_europe"},
                ],
            )
            seen_leagues: list[int] = []

            def fake_get(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                if "ids" not in params:
                    lid = int(params["league"])
                    seen_leagues.append(lid)
                    if lid == 39:
                        raise PlanRestrictionError("Plan does not cover this league/season.")
                    return _make_league_fixtures_payload(140, 2024, list(range(7001, 7041)))  # 2 batches
                return {"errors": [], "results": 20, "response": []}

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get),
                mock.patch.object(fetch_fixtures_harvest, "load_api_key", return_value="test-key"),
            ):
                # Cap at 3 requests: 1 (39 restricted) + 1 (140 fixture_ids) + 1 (140 batch_001) -> pause before batch_002
                rc = fetch_fixtures_harvest.main(
                    [
                        "--config",
                        str(config_path),
                        "--raw-fixtures-dir",
                        str(raw_dir),
                        "--seasons",
                        "2024",
                        "--league-ids",
                        "39,140",
                        "--max-requests",
                        "3",
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc, 0)
                self.assertEqual(seen_leagues, [39, 140])
                la_liga_dir = raw_dir / "season=2024" / "league=140_la-liga"
                self.assertTrue((la_liga_dir / "fixture_ids.json").is_file())
                self.assertTrue((la_liga_dir / "batch_001.json").is_file())
                self.assertFalse((la_liga_dir / "batch_002.json").exists())
                self.assertFalse((la_liga_dir / "_complete.json").exists())


class TestCoachSilverBuilder(unittest.TestCase):
    def test_mid_season_coach_change_splits_rows_and_deduplicates_fixtures(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_fixtures"
            out_csv = tmp_path / "silver" / "coach_season_club.csv"
            config_path = _write_test_config(
                tmp_path / "competitions.json",
                [
                    {"id": 39, "name": "Premier League", "country": "England", "type": "League", "tier": "top_5_europe"},
                    {"id": 2, "name": "UEFA Champions League", "country": "World", "type": "Cup", "tier": "continental_cups"},
                ],
                active_season=2024,
            )

            coach_a = {"id": 10, "name": "Coach Alpha", "photo": "https://img/10.png"}
            coach_b = {"id": 20, "name": "Coach Beta", "photo": "https://img/20.png"}
            opp_coach = {"id": 99, "name": "Opp Manager", "photo": "https://img/99.png"}

            # Match 1 (League): Club 33 managed by Coach Alpha (wins 2-0)
            m1 = _make_fixture_detail(
                90001,
                season=2024,
                league_id=39,
                match_date="2024-09-01T15:00:00+00:00",
                home_id=33,
                home_name="Manchester United",
                away_id=42,
                away_name="Arsenal",
                goals_home=2,
                goals_away=0,
                home_coach=coach_a,
                away_coach=opp_coach,
                home_formation="4-2-3-1",
                away_formation="4-3-3",
            )
            # Match 2 (League): Club 33 mid-season switch to Coach Beta (draws 1-1)
            m2 = _make_fixture_detail(
                90002,
                season=2024,
                league_id=39,
                match_date="2024-11-24T15:00:00+00:00",
                home_id=33,
                home_name="Manchester United",
                away_id=42,
                away_name="Arsenal",
                goals_home=1,
                goals_away=1,
                home_coach=coach_b,
                away_coach=opp_coach,
                home_formation="3-4-2-1",
                away_formation="4-3-3",
            )
            # Match 3 (Cup): Club 33 managed by Coach Beta (wins 3-1)
            m3 = _make_fixture_detail(
                90003,
                season=2024,
                league_id=2,
                league_name="UEFA Champions League",
                league_country="World",
                match_date="2024-12-10T20:00:00+00:00",
                home_id=33,
                home_name="Manchester United",
                away_id=42,
                away_name="Arsenal",
                goals_home=3,
                goals_away=1,
                home_coach=coach_b,
                away_coach=None,  # Missing away coach -> away side must be skipped
                home_formation="3-4-3",
            )

            # Write m1 & m2 to league 39, and also duplicate m1 in cup batch to verify deduplication
            league_batch = raw_dir / "season=2024" / "league=39_premier-league" / "batch_001.json"
            league_batch.parent.mkdir(parents=True, exist_ok=True)
            league_batch.write_text(json.dumps({"response": [m1, m2]}), encoding="utf-8")

            cup_batch = raw_dir / "season=2024" / "league=2_uefa-champions-league" / "batch_001.json"
            cup_batch.parent.mkdir(parents=True, exist_ok=True)
            cup_batch.write_text(json.dumps({"response": [m1, m3]}), encoding="utf-8")

            summary = build_coach_silver.build_coach_silver(
                raw_fixtures_dir=raw_dir,
                out_file=out_csv,
                config_path=config_path,
                skip_elo=True,
                gzip_output=True,
            )

            self.assertEqual(summary.unique_fixtures_loaded, 3)
            self.assertEqual(summary.total_rows, 3)  # Coach Alpha (33), Coach Beta (33), Opp Manager (42)
            self.assertTrue(out_csv.is_file())
            self.assertTrue(out_csv.with_name("coach_season_club.csv.gz").is_file())

            with out_csv.open("r", encoding="utf-8", newline="") as fh:
                rows = {r["record_id_identity"]: r for r in csv.DictReader(fh)}

            self.assertIn("10_33_2024", rows)
            self.assertIn("20_33_2024", rows)
            self.assertIn("99_42_2024", rows)

            alpha = rows["10_33_2024"]
            self.assertEqual(alpha["matches_results"], "1")
            self.assertEqual(alpha["wins_results"], "1")
            self.assertEqual(alpha["points_results"], "3")
            self.assertEqual(alpha["clean_sheets_results"], "1")
            self.assertEqual(alpha["is_current_season_identity"], "True")
            self.assertEqual(alpha["last_season_seen_identity"], "2024")
            self.assertEqual(alpha["first_match_date_identity"], "2024-09-01")
            self.assertEqual(alpha["last_match_date_identity"], "2024-09-01")

            beta = rows["20_33_2024"]
            self.assertEqual(beta["matches_results"], "2")
            self.assertEqual(beta["wins_results"], "1")
            self.assertEqual(beta["draws_results"], "1")
            self.assertEqual(beta["points_results"], "4")
            self.assertEqual(beta["competitions_count_identity"], "2")
            # Tie 1-1 between League (39) and Cup (2) -> domestic League wins
            self.assertEqual(beta["primary_league_id_identity"], "39")
            self.assertEqual(beta["formations_used_count_tactical"], "2")
            self.assertEqual(beta["first_match_date_identity"], "2024-11-24")
            self.assertEqual(beta["last_match_date_identity"], "2024-12-10")

            # Verify gzip matches plain CSV
            with gzip.open(out_csv.with_name("coach_season_club.csv.gz"), "rt", encoding="utf-8") as gz_fh:
                gz_rows = list(csv.DictReader(gz_fh))
            self.assertEqual(len(gz_rows), 3)

    def test_exact_xg_poisson_xpts_tactical_and_elo_calculations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_fixtures"
            out_csv = tmp_path / "silver" / "coach_season_club.csv"
            config_path = _write_test_config(
                tmp_path / "competitions.json",
                [{"id": 39, "name": "Premier League", "country": "England", "type": "League", "tier": "top_5_europe"}],
                active_season=2025,
            )

            pep = {"id": 4, "name": "Pep Guardiola", "photo": "https://img/4.png"}
            opp = {"id": 5, "name": "Opponent Boss", "photo": "https://img/5.png"}

            # Match 1: Man City 3-1 Arsenal (xG: 2.10 vs 0.80), formation 4-2-3-1
            m1 = _make_fixture_detail(
                80001,
                season=2024,
                match_date="2024-08-20T15:00:00+00:00",
                home_id=50,
                home_name="Manchester City",
                away_id=42,
                away_name="Arsenal",
                goals_home=3,
                goals_away=1,
                home_coach=pep,
                away_coach=opp,
                home_formation="4-2-3-1",
                away_formation="4-3-3",
                home_stats={
                    "Ball Possession": "64%",
                    "Total Shots": 16,
                    "Shots on Goal": 7,
                    "Shots insidebox": 12,
                    "Total passes": 600,
                    "Passes accurate": 540,
                    "Passes %": "90%",
                    "Corner Kicks": 8,
                    "Fouls": 9,
                    "expected_goals": "2.10",
                    "goals_prevented": "0.35",
                },
                away_stats={
                    "Ball Possession": "36%",
                    "Total Shots": 8,
                    "Shots on Goal": 3,
                    "Shots insidebox": 4,
                    "Total passes": 340,
                    "Passes accurate": 272,
                    "Passes %": "80%",
                    "Corner Kicks": 3,
                    "Fouls": 12,
                    "expected_goals": "0.80",
                    "goals_prevented": "-0.50",
                },
            )
            # Match 2: Man City 0-0 Arsenal (xG: 1.40 vs 1.10), formation 3-2-4-1
            m2 = _make_fixture_detail(
                80002,
                season=2024,
                match_date="2024-09-20T15:00:00+00:00",
                home_id=50,
                home_name="Manchester City",
                away_id=42,
                away_name="Arsenal",
                goals_home=0,
                goals_away=0,
                home_coach=pep,
                away_coach=opp,
                home_formation="3-2-4-1",
                away_formation="4-4-2",
                home_stats={
                    "Ball Possession": "58%",
                    "Total Shots": 14,
                    "Shots on Goal": 5,
                    "Shots insidebox": 9,
                    "Total passes": 500,
                    "Passes accurate": 440,
                    "Passes %": "88%",
                    "Corner Kicks": 6,
                    "Fouls": 11,
                    "expected_goals": "1.40",
                    "goals_prevented": "0.25",
                },
                away_stats={
                    "Ball Possession": "42%",
                    "Total Shots": 10,
                    "Shots on Goal": 4,
                    "Shots insidebox": 5,
                    "Total passes": 360,
                    "Passes accurate": 288,
                    "Passes %": "80%",
                    "Corner Kicks": 4,
                    "Fouls": 14,
                    "expected_goals": "1.10",
                },
            )
            # Match 3: Man City 2-1 Arsenal (NO xG for away -> excluded from xG sample!), formation 4-2-3-1
            m3 = _make_fixture_detail(
                80003,
                season=2024,
                match_date="2024-10-20T15:00:00+00:00",
                home_id=50,
                home_name="Manchester City",
                away_id=42,
                away_name="Arsenal",
                goals_home=2,
                goals_away=1,
                home_coach=pep,
                away_coach=opp,
                home_formation="4-2-3-1",
                away_formation="4-3-3",
                home_stats={
                    "Ball Possession": "70%",
                    "Total Shots": 20,
                    "Shots on Goal": 9,
                    "Shots insidebox": 14,
                    "Total passes": 700,
                    "Passes accurate": 644,
                    "Passes %": "92%",
                    "Corner Kicks": 10,
                    "Fouls": 7,
                    "expected_goals": "2.50",  # Opponent has null xG -> must NOT enter xG sample
                },
                away_stats={
                    "Ball Possession": "30%",
                    "Total Shots": 6,
                    "Shots on Goal": 2,
                    "Shots insidebox": 3,
                    "Total passes": 300,
                    "Passes accurate": 240,
                    "Passes %": "80%",
                    "Corner Kicks": 2,
                    "Fouls": 13,
                    "expected_goals": None,
                },
            )

            batch_path = raw_dir / "season=2024" / "league=39_premier-league" / "batch_001.json"
            batch_path.parent.mkdir(parents=True, exist_ok=True)
            batch_path.write_text(json.dumps({"response": [m1, m2, m3]}), encoding="utf-8")

            # Seed offline ClubElo cache snapshot for season 2024 (2025-01-15.csv)
            elo_cache_dir = tmp_path / "elo_cache"
            elo_cache_dir.mkdir(parents=True, exist_ok=True)
            (elo_cache_dir / "2025-01-15.csv").write_text(
                "Rank,Club,Country,Level,Elo,From,To\n"
                "1,Man City,ENG,1,2000.0,2025-01-01,2025-02-01\n"
                "2,Arsenal,ENG,1,1900.0,2025-01-01,2025-02-01\n",
                encoding="utf-8",
            )
            elo_client = ClubEloClient(cache_dir=elo_cache_dir, use_cache=True, offline=True)

            summary = build_coach_silver.build_coach_silver(
                raw_fixtures_dir=raw_dir,
                out_file=out_csv,
                config_path=config_path,
                skip_elo=False,
                clubelo_client=elo_client,
            )

            self.assertEqual(summary.total_rows, 2)
            self.assertEqual(summary.elo_matched_rows, 2)
            self.assertAlmostEqual(summary.elo_match_rate_pct, 100.0)

            with out_csv.open("r", encoding="utf-8", newline="") as fh:
                rows = {r["record_id_identity"]: r for r in csv.DictReader(fh)}

            city = rows["4_50_2024"]

            # Results over all 3 matches: 2W 1D 0L -> 7 pts, 5 GF, 2 GA
            self.assertEqual(city["matches_results"], "3")
            self.assertEqual(city["wins_results"], "2")
            self.assertEqual(city["draws_results"], "1")
            self.assertEqual(city["losses_results"], "0")
            self.assertEqual(city["points_results"], "7")
            self.assertEqual(city["ppg_results"], "2.33")
            self.assertEqual(city["goals_for_results"], "5")
            self.assertEqual(city["goals_against_results"], "2")
            self.assertEqual(city["goal_diff_results"], "3")
            self.assertEqual(city["clean_sheets_results"], "1")
            self.assertEqual(city["failed_to_score_results"], "1")
            self.assertEqual(city["is_current_season_identity"], "False")

            # xG strictly over m1 + m2 (2 of 3 matches -> 66.67% coverage)
            expected_xpts = _reference_poisson_xpts(2.10, 0.80) + _reference_poisson_xpts(1.40, 1.10)
            self.assertEqual(city["xg_matches_xg"], "2")
            self.assertEqual(city["xg_coverage_pct_xg"], "66.67")
            self.assertEqual(city["xg_for_xg"], "3.5")
            self.assertEqual(city["xg_against_xg"], "1.9")
            self.assertEqual(city["xg_diff_xg"], "1.6")
            self.assertEqual(city["xg_for_pg_xg"], "1.75")
            self.assertEqual(city["xg_against_pg_xg"], "0.95")
            self.assertEqual(city["xg_diff_pg_xg"], "0.8")
            # Goals in xG matches = 3 + 0 = 3; GA in xG matches = 1 + 0 = 1; Points in xG matches = 3 + 1 = 4
            self.assertEqual(city["goals_minus_xg_xg"], "-0.5")
            self.assertEqual(city["goals_against_minus_xga_xg"], "-0.9")
            self.assertAlmostEqual(float(city["xpts_xg"]), round(expected_xpts, 2), places=2)
            self.assertAlmostEqual(float(city["xpts_pg_xg"]), round(expected_xpts / 2.0, 2), places=2)
            self.assertAlmostEqual(
                float(city["points_minus_xpts_xg"]),
                round(4.0 - expected_xpts, 2),
                places=2,
            )
            self.assertEqual(city["goals_prevented_total_xg"], "0.6")

            # Tactical:
            # possession = (64 + 58 + 70) / 3 = 64.0
            # shots_for_pg = (16 + 14 + 20) / 3 = 16.67
            # shots_against_pg = (8 + 10 + 6) / 3 = 8.0
            # shots_on_target_pg = (7 + 5 + 9) / 3 = 7.0
            # shots_insidebox_pct = (12 + 9 + 14) / (16 + 14 + 20) * 100 = 35 / 50 * 100 = 70.0
            # passes_pg = (600 + 500 + 700) / 3 = 600.0
            # pass_accuracy_pct = (540 + 440 + 644) / (600 + 500 + 700) * 100 = 1624 / 1800 * 100 = 90.22
            # corners_pg = (8 + 6 + 10) / 3 = 8.0
            # fouls_pg = (9 + 11 + 7) / 3 = 9.0
            # formations: 4-2-3-1 (2x), 3-2-4-1 (1x) -> primary=4-2-3-1, count=2
            self.assertEqual(city["possession_avg_pct_tactical"], "64.0")
            self.assertEqual(city["shots_for_pg_tactical"], "16.67")
            self.assertEqual(city["shots_against_pg_tactical"], "8.0")
            self.assertEqual(city["shots_on_target_pg_tactical"], "7.0")
            self.assertEqual(city["shots_insidebox_pct_tactical"], "70.0")
            self.assertEqual(city["passes_pg_tactical"], "600.0")
            self.assertEqual(city["pass_accuracy_pct_tactical"], "90.22")
            self.assertEqual(city["corners_pg_tactical"], "8.0")
            self.assertEqual(city["fouls_pg_tactical"], "9.0")
            self.assertEqual(city["primary_formation_tactical"], "4-2-3-1")
            self.assertEqual(city["formations_used_count_tactical"], "2")

            # ClubElo: Man City 2000.0 vs league avg 1950.0 -> diff +50.0
            self.assertEqual(city["team_elo_elo"], "2000.0")
            self.assertEqual(city["league_avg_elo_elo"], "1950.0")
            self.assertEqual(city["team_vs_league_elo_diff_elo"], "50.0")


if __name__ == "__main__":
    unittest.main()
