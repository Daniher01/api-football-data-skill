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

from scripts import (
    build_coach_silver,
    fetch_coaches_master,
    fetch_fixtures_harvest,
    fetch_standings,
    fetch_transfers,
)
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


def _write_coach_silver_csv(path: Path, rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "coach_id_identity",
        "coach_name_identity",
        "coach_photo_identity",
        "team_id_identity",
        "team_name_identity",
        "season_identity",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for r in rows:
            writer.writerow(r)
    return path


class TestCoachesMasterHarvesterAndBuilder(unittest.TestCase):
    def test_height_and_weight_parsing(self) -> None:
        self.assertEqual(fetch_coaches_master.parse_height_cm("180 cm"), 180)
        self.assertEqual(fetch_coaches_master.parse_height_cm("182cm"), 182)
        self.assertEqual(fetch_coaches_master.parse_height_cm("1.82 m"), 182)
        self.assertEqual(fetch_coaches_master.parse_height_cm("1,79 m"), 179)
        self.assertEqual(fetch_coaches_master.parse_height_cm("178"), 178)
        self.assertEqual(fetch_coaches_master.parse_height_cm(185), 185)
        self.assertEqual(fetch_coaches_master.parse_height_cm(1.75), 175)
        self.assertIsNone(fetch_coaches_master.parse_height_cm(None))
        self.assertIsNone(fetch_coaches_master.parse_height_cm(""))
        self.assertIsNone(fetch_coaches_master.parse_height_cm("N/A"))
        self.assertIsNone(fetch_coaches_master.parse_height_cm(0))
        self.assertIsNone(fetch_coaches_master.parse_height_cm(False))

        self.assertEqual(fetch_coaches_master.parse_weight_kg("75 kg"), 75)
        self.assertEqual(fetch_coaches_master.parse_weight_kg("75.6 kg"), 76)
        self.assertEqual(fetch_coaches_master.parse_weight_kg("80kg"), 80)
        self.assertEqual(fetch_coaches_master.parse_weight_kg(72), 72)
        self.assertIsNone(fetch_coaches_master.parse_weight_kg(None))
        self.assertIsNone(fetch_coaches_master.parse_weight_kg(""))
        self.assertIsNone(fetch_coaches_master.parse_weight_kg("unknown"))
        self.assertIsNone(fetch_coaches_master.parse_weight_kg(0))
        self.assertIsNone(fetch_coaches_master.parse_weight_kg(True))

    def test_harvester_caching_resume_circuit_breaker_and_fetch_missing_by_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_csv = _write_coach_silver_csv(
                tmp_path / "silver" / "coach_season_club.csv",
                [
                    {
                        "coach_id_identity": 4,
                        "coach_name_identity": "Pep Guardiola",
                        "coach_photo_identity": "https://img/4.png",
                        "team_id_identity": 50,
                        "team_name_identity": "Manchester City",
                        "season_identity": 2024,
                    },
                    {
                        "coach_id_identity": 19,
                        "coach_name_identity": "Mikel Arteta",
                        "coach_photo_identity": "https://img/19.png",
                        "team_id_identity": 42,
                        "team_name_identity": "Arsenal",
                        "season_identity": 2024,
                    },
                    {
                        "coach_id_identity": 777,
                        "coach_name_identity": "Caretaker Boss",
                        "coach_photo_identity": "https://img/777.png",
                        "team_id_identity": 42,
                        "team_name_identity": "Arsenal",
                        "season_identity": 2023,
                    },
                ],
            )
            raw_dir = tmp_path / "raw_coaches"
            out_csv = tmp_path / "silver" / "coaches_master.csv"

            # Run 1: team 42 succeeds, team 50 hits circuit breaker -> clean exit 0
            calls_run1: list[tuple[str, dict]] = []

            def fake_get_run1(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                calls_run1.append((endpoint, dict(params)))
                if params.get("team") == 42:
                    return {
                        "get": "coachs",
                        "parameters": {"team": "42"},
                        "errors": [],
                        "results": 1,
                        "response": [
                            {
                                "id": 19,
                                "name": "Mikel Arteta",
                                "firstname": "Mikel",
                                "lastname": "Arteta Amatriain",
                                "age": 43,
                                "birth": {"date": "1982-03-26", "place": "San Sebastián", "country": "Spain"},
                                "nationality": "Spain",
                                "height": "175 cm",
                                "weight": "69 kg",
                                "photo": "https://api/19.png",
                                "team": {"id": 42, "name": "Arsenal"},
                                "career": [
                                    {"team": {"id": 42, "name": "Arsenal"}, "start": "2019-12-20", "end": None}
                                ],
                            }
                        ],
                    }
                raise CircuitBreakerOpenError("Daily quota safety margin reached.")

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_run1),
                mock.patch.object(fetch_coaches_master, "load_api_key", return_value="test-key"),
            ):
                rc1 = fetch_coaches_master.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-coaches-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc1, 0)
                self.assertEqual(calls_run1, [("/coachs", {"team": 42}), ("/coachs", {"team": 50})])
                self.assertTrue((raw_dir / "team_42.json").is_file())
                self.assertFalse((raw_dir / "team_50.json").exists())

            # Run 2: resumes team 50 only (skips cached team_42.json), then fetches missing coach 777 by id
            calls_run2: list[tuple[str, dict]] = []

            def fake_get_run2(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                calls_run2.append((endpoint, dict(params)))
                if params.get("team") == 50:
                    return {
                        "get": "coachs",
                        "parameters": {"team": "50"},
                        "errors": [],
                        "results": 1,
                        "response": [
                            {
                                "id": 4,
                                "name": "Pep Guardiola",
                                "firstname": "Josep",
                                "lastname": "Guardiola i Sala",
                                "age": 54,
                                "birth": {"date": "1971-01-18", "place": "Santpedor", "country": "Spain"},
                                "nationality": "Spain",
                                "height": "180 cm",
                                "weight": "75 kg",
                                "photo": "https://api/4.png",
                                "team": {"id": 50, "name": "Manchester City"},
                                "career": [
                                    {"team": {"id": 50, "name": "Manchester City"}, "start": "2016-07-01", "end": None}
                                ],
                            }
                        ],
                    }
                if params.get("id") == 777:
                    return {
                        "get": "coachs",
                        "parameters": {"id": "777"},
                        "errors": [],
                        "results": 1,
                        "response": [
                            {
                                "id": 777,
                                "name": "Caretaker Boss",
                                "nationality": "England",
                                "height": "1.81 m",
                                "weight": "78 kg",
                                "career": [],
                            }
                        ],
                    }
                raise AssertionError(f"Unexpected API call: {endpoint} {params}")

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_run2),
                mock.patch.object(fetch_coaches_master, "load_api_key", return_value="test-key"),
            ):
                rc2 = fetch_coaches_master.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-coaches-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--fetch-missing-by-id",
                        "--delay",
                        "0",
                        "--gzip",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(calls_run2, [("/coachs", {"team": 50}), ("/coachs", {"id": 777})])
                self.assertTrue((raw_dir / "team_50.json").is_file())
                self.assertTrue((raw_dir / "coach_777.json").is_file())
                self.assertTrue(out_csv.is_file())
                self.assertTrue(out_csv.with_name("coaches_master.csv.gz").is_file())

            # Run 3: completely idempotent (0 API calls)
            calls_run3: list[tuple[str, dict]] = []

            def fake_get_run3(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                calls_run3.append((endpoint, dict(params or {})))
                return {"response": []}

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_run3),
                mock.patch.object(fetch_coaches_master, "load_api_key", return_value="test-key"),
            ):
                rc3 = fetch_coaches_master.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-coaches-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--fetch-missing-by-id",
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc3, 0)
                self.assertEqual(calls_run3, [])

    def test_deduplication_and_silver_fallback_merge_offline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_coaches"
            raw_dir.mkdir(parents=True, exist_ok=True)
            out_csv = tmp_path / "silver" / "coaches_master.csv"

            # Same coach (id=4) appears in two different team JSONs with complementary fields and overlapping career
            (raw_dir / "team_50.json").write_text(
                json.dumps(
                    {
                        "response": [
                            {
                                "id": 4,
                                "name": "Pep Guardiola",
                                "firstname": "Josep",
                                "lastname": "Guardiola i Sala",
                                "age": 54,
                                "birth": {"date": "1971-01-18", "place": "Santpedor", "country": "Spain"},
                                "nationality": "Spain",
                                "height": "180 cm",
                                "weight": None,
                                "photo": "https://api/4.png",
                                "team": {"id": 50, "name": "Manchester City"},
                                "career": [
                                    {"team": {"id": 50, "name": "Manchester City"}, "start": "2016-07-01", "end": None},
                                    {"team": {"id": 157, "name": "Bayern Munich"}, "start": "2013-07-01", "end": "2016-06-30"},
                                ],
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            (raw_dir / "team_529.json").write_text(
                json.dumps(
                    {
                        "response": [
                            {
                                "id": 4,
                                "name": "Pep Guardiola",
                                "weight": "75 kg",
                                "career": [
                                    {"team": {"id": 157, "name": "Bayern Munich"}, "start": "2013-07-01", "end": "2016-06-30"},
                                    {"team": {"id": 529, "name": "Barcelona"}, "start": "2008-07-01", "end": "2012-06-30"},
                                    {"team": {"id": 529, "name": "Barcelona"}, "start": "2007-07-01", "end": "2008-06-30"},
                                ],
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )

            # Coach 999 exists ONLY in coach_season_club.csv -> must be merged via fallback
            silver_csv = _write_coach_silver_csv(
                tmp_path / "silver" / "coach_season_club.csv",
                [
                    {
                        "coach_id_identity": 4,
                        "coach_name_identity": "P. Guardiola",
                        "coach_photo_identity": "https://silver/4.png",
                        "team_id_identity": 50,
                        "team_name_identity": "Manchester City",
                        "season_identity": 2024,
                    },
                    {
                        "coach_id_identity": 999,
                        "coach_name_identity": "Old Name",
                        "coach_photo_identity": "https://silver/999-old.png",
                        "team_id_identity": 99,
                        "team_name_identity": "Club X",
                        "season_identity": 2023,
                    },
                    {
                        "coach_id_identity": 999,
                        "coach_name_identity": "Interim Manager",
                        "coach_photo_identity": "https://silver/999-new.png",
                        "team_id_identity": 99,
                        "team_name_identity": "Club X",
                        "season_identity": 2024,
                    },
                ],
            )

            rc = fetch_coaches_master.main(
                [
                    "--offline",
                    "--coach-silver-csv",
                    str(silver_csv),
                    "--raw-coaches-dir",
                    str(raw_dir),
                    "--out-file",
                    str(out_csv),
                    "--gzip",
                ]
            )
            self.assertEqual(rc, 0)

            with out_csv.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(reader.fieldnames, fetch_coaches_master.COACHES_MASTER_COLUMNS)
                rows = {int(r["coach_id"]): r for r in reader}

            self.assertEqual(set(rows.keys()), {4, 999})

            pep = rows[4]
            self.assertEqual(pep["coach_name"], "Pep Guardiola")
            self.assertEqual(pep["firstname"], "Josep")
            self.assertEqual(pep["lastname"], "Guardiola i Sala")
            self.assertEqual(pep["age"], "54")
            self.assertEqual(pep["birth_date"], "1971-01-18")
            self.assertEqual(pep["birth_place"], "Santpedor")
            self.assertEqual(pep["birth_country"], "Spain")
            self.assertEqual(pep["nationality"], "Spain")
            self.assertEqual(pep["height_cm"], "180")
            self.assertEqual(pep["weight_kg"], "75")  # merged from team_529.json
            self.assertEqual(pep["photo_url"], "https://api/4.png")
            self.assertEqual(pep["current_team_id"], "50")
            self.assertEqual(pep["current_team_name"], "Manchester City")
            # 3 distinct clubs (50, 157, 529) across 4 stints
            self.assertEqual(pep["career_clubs_count"], "3")
            self.assertEqual(pep["career_first_start"], "2007-07-01")
            career_parsed = json.loads(pep["career_json"])
            self.assertEqual(len(career_parsed), 4)
            self.assertEqual(career_parsed[0]["team_id"], 50)
            self.assertEqual(career_parsed[-1]["start"], "2007-07-01")

            # Fallback coach 999 uses latest season's name & photo
            fallback = rows[999]
            self.assertEqual(fallback["coach_name"], "Interim Manager")
            self.assertEqual(fallback["photo_url"], "https://silver/999-new.png")
            self.assertEqual(fallback["firstname"], "")
            self.assertEqual(fallback["height_cm"], "")
            self.assertEqual(fallback["career_clubs_count"], "")
            self.assertEqual(fallback["career_json"], "")

            # Gzip copy matches
            with gzip.open(out_csv.with_name("coaches_master.csv.gz"), "rt", encoding="utf-8") as gz_fh:
                gz_rows = list(csv.DictReader(gz_fh))
            self.assertEqual(len(gz_rows), 2)

    def test_plan_restriction_skips_team_and_continues(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_csv = _write_coach_silver_csv(
                tmp_path / "silver" / "coach_season_club.csv",
                [
                    {
                        "coach_id_identity": 10,
                        "coach_name_identity": "Coach A",
                        "coach_photo_identity": "https://img/10.png",
                        "team_id_identity": 100,
                        "team_name_identity": "Restricted FC",
                        "season_identity": 2024,
                    },
                    {
                        "coach_id_identity": 20,
                        "coach_name_identity": "Coach B",
                        "coach_photo_identity": "https://img/20.png",
                        "team_id_identity": 200,
                        "team_name_identity": "Allowed FC",
                        "season_identity": 2024,
                    },
                ],
            )
            raw_dir = tmp_path / "raw_coaches"
            out_csv = tmp_path / "silver" / "coaches_master.csv"

            def fake_get(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self_client.state.requests_made += 1
                params = params or {}
                if params.get("team") == 100:
                    raise PlanRestrictionError("Plan does not cover this team.")
                return {
                    "response": [
                        {"id": 20, "name": "Coach B", "nationality": "France", "career": []}
                    ]
                }

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get),
                mock.patch.object(fetch_coaches_master, "load_api_key", return_value="test-key"),
            ):
                rc = fetch_coaches_master.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-coaches-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc, 0)
                self.assertFalse((raw_dir / "team_100.json").exists())
                self.assertTrue((raw_dir / "team_200.json").is_file())

                with out_csv.open("r", encoding="utf-8", newline="") as fh:
                    rows = {int(r["coach_id"]): r for r in csv.DictReader(fh)}
                # Both coaches present: 20 from API, 10 via fallback
                self.assertEqual(set(rows.keys()), {10, 20})
                self.assertEqual(rows[20]["nationality"], "France")
                self.assertEqual(rows[10]["coach_name"], "Coach A")


class TestFetchStandings(unittest.TestCase):
    def test_standings_multi_group_flattening_and_offline_gzip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_standings"
            season_dir = raw_dir / "season=2024"
            season_dir.mkdir(parents=True, exist_ok=True)

            payload = {
                "results": 1,
                "response": [
                    {
                        "league": {
                            "id": 2,
                            "name": "UEFA Champions League",
                            "country": "World",
                            "season": 2024,
                            "standings": [
                                [
                                    {
                                        "rank": 1,
                                        "team": {"id": 50, "name": "Manchester City"},
                                        "points": 15,
                                        "goalsDiff": 10,
                                        "group": "Group A",
                                        "form": "WWWWW",
                                        "status": "same",
                                        "description": "Promotion - Round of 16",
                                        "all": {
                                            "played": 6,
                                            "win": 5,
                                            "draw": 0,
                                            "lose": 1,
                                            "goals": {"for": 16, "against": 6},
                                        },
                                    },
                                    {
                                        "rank": 2,
                                        "team": {"id": 529, "name": "Barcelona"},
                                        "points": 12,
                                        "goalsDiff": 5,
                                        "group": "Group A",
                                        "form": "WWLWW",
                                        "status": "up",
                                        "description": "Promotion - Round of 16",
                                        "all": {
                                            "played": 6,
                                            "win": 4,
                                            "draw": 0,
                                            "lose": 2,
                                            "goals": {"for": 12, "against": 7},
                                        },
                                    },
                                ],
                                [
                                    {
                                        "rank": 1,
                                        "team": {"id": 541, "name": "Real Madrid"},
                                        "points": 16,
                                        "goalsDiff": 11,
                                        "group": "Group B",
                                        "form": "WWDWW",
                                        "status": "same",
                                        "description": "Promotion - Round of 16",
                                        "all": {
                                            "played": 6,
                                            "win": 5,
                                            "draw": 1,
                                            "lose": 0,
                                            "goals": {"for": 14, "against": 3},
                                        },
                                    }
                                ],
                            ],
                        }
                    }
                ],
            }
            (season_dir / "league=2_uefa-champions-league.json").write_text(
                json.dumps(payload), encoding="utf-8"
            )

            out_csv = tmp_path / "silver" / "league_standings.csv"
            with mock.patch.object(
                fetch_standings,
                "load_api_key",
                side_effect=AssertionError("Offline mode must not load API key"),
            ):
                rc = fetch_standings.main(
                    [
                        "--raw-standings-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--offline",
                        "--gzip",
                    ]
                )

            self.assertEqual(rc, 0)
            self.assertTrue(out_csv.is_file())
            gz_path = out_csv.with_name("league_standings.csv.gz")
            self.assertTrue(gz_path.is_file())

            with out_csv.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(reader.fieldnames, fetch_standings.STANDINGS_SILVER_COLUMNS)
                rows = list(reader)

            self.assertEqual(len(rows), 3)
            self.assertEqual(rows[0]["group_name"], "Group A")
            self.assertEqual(rows[0]["rank"], "1")
            self.assertEqual(rows[0]["team_id"], "50")
            self.assertEqual(rows[0]["points"], "15")
            self.assertEqual(rows[0]["goal_diff"], "10")
            self.assertEqual(rows[0]["played"], "6")
            self.assertEqual(rows[0]["wins"], "5")
            self.assertEqual(rows[0]["draws"], "0")
            self.assertEqual(rows[0]["losses"], "1")
            self.assertEqual(rows[0]["goals_for"], "16")
            self.assertEqual(rows[0]["goals_against"], "6")
            self.assertEqual(rows[0]["form"], "WWWWW")
            self.assertEqual(rows[0]["status"], "same")
            self.assertEqual(rows[0]["description"], "Promotion - Round of 16")

            self.assertEqual(rows[2]["group_name"], "Group B")
            self.assertEqual(rows[2]["team_id"], "541")
            self.assertEqual(rows[2]["team_name"], "Real Madrid")

            with gzip.open(gz_path, "rt", encoding="utf-8", newline="") as gz_fh:
                gz_rows = list(csv.DictReader(gz_fh))
            self.assertEqual(len(gz_rows), 3)

    def test_standings_resumable_plan_restriction_and_circuit_breaker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config_path = _write_test_config(
                tmp_path / "competitions.json",
                [
                    {"id": 39, "name": "Premier League", "country": "England"},
                    {"id": 140, "name": "La Liga", "country": "Spain"},
                ],
            )
            raw_dir = tmp_path / "raw_standings"
            out_csv = tmp_path / "silver" / "league_standings.csv"
            calls: list[tuple[int, int]] = []

            def fake_get(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self.assertEqual(endpoint, "/standings")
                params = params or {}
                lid = int(params["league"])
                ssn = int(params["season"])
                calls.append((lid, ssn))
                self_client.state.requests_made += 1
                if lid == 140 and ssn == 2023:
                    raise PlanRestrictionError("Plan does not cover season 2023.")
                return {
                    "results": 1,
                    "response": [
                        {
                            "league": {
                                "id": lid,
                                "name": "League",
                                "country": "Country",
                                "season": ssn,
                                "standings": [
                                    [
                                        {
                                            "rank": 1,
                                            "team": {"id": lid * 10, "name": f"Team {lid}"},
                                            "points": 80,
                                            "goalsDiff": 30,
                                            "group": "Regular",
                                            "form": "WWWWW",
                                            "status": "same",
                                            "description": "Champion",
                                            "all": {
                                                "played": 38,
                                                "win": 25,
                                                "draw": 5,
                                                "lose": 8,
                                                "goals": {"for": 70, "against": 40},
                                            },
                                        }
                                    ]
                                ],
                            }
                        }
                    ],
                }

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get),
                mock.patch.object(fetch_standings, "load_api_key", return_value="test-key"),
            ):
                rc1 = fetch_standings.main(
                    [
                        "--config",
                        str(config_path),
                        "--seasons",
                        "2023,2024",
                        "--raw-standings-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc1, 0)
                self.assertEqual(calls, [(39, 2023), (39, 2024), (140, 2023), (140, 2024)])
                self.assertTrue((raw_dir / "season=2023" / "league=39_premier-league.json").is_file())
                self.assertFalse((raw_dir / "season=2023" / "league=140_la-liga.json").exists())
                self.assertTrue((raw_dir / "season=2024" / "league=140_la-liga.json").is_file())

                # Second run skips existing Bronze files and only retries the missing (140, 2023)
                calls.clear()
                rc2 = fetch_standings.main(
                    [
                        "--config",
                        str(config_path),
                        "--seasons",
                        "2024",
                        "--raw-standings-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(calls, [])

            # CircuitBreakerOpenError exits cleanly with 0
            def fake_get_cb(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                raise CircuitBreakerOpenError("Daily quota reached.")

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_cb),
                mock.patch.object(fetch_standings, "load_api_key", return_value="test-key"),
            ):
                rc_cb = fetch_standings.main(
                    [
                        "--config",
                        str(config_path),
                        "--seasons",
                        "2025",
                        "--raw-standings-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc_cb, 0)


class TestFetchTransfers(unittest.TestCase):
    def test_infer_transfer_season(self) -> None:
        self.assertEqual(fetch_transfers.infer_transfer_season("2024-07-01"), 2024)
        self.assertEqual(fetch_transfers.infer_transfer_season("2024-08-31"), 2024)
        self.assertEqual(fetch_transfers.infer_transfer_season("2024-12-15"), 2024)
        self.assertEqual(fetch_transfers.infer_transfer_season("2024-06-30"), 2023)
        self.assertEqual(fetch_transfers.infer_transfer_season("2024-01-15"), 2023)
        self.assertEqual(fetch_transfers.infer_transfer_season("2024-08-10T00:00:00+00:00"), 2024)
        self.assertIsNone(fetch_transfers.infer_transfer_season(""))
        self.assertIsNone(fetch_transfers.infer_transfer_season(None))
        self.assertIsNone(fetch_transfers.infer_transfer_season("not-a-date"))
        self.assertIsNone(fetch_transfers.infer_transfer_season("2024-13-01"))
        self.assertIsNone(fetch_transfers.infer_transfer_season("2024-02-30"))
        self.assertIsNone(fetch_transfers.infer_transfer_season("2024-08"))

    def test_transfers_deduplication_and_offline_gzip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw_transfers"
            raw_dir.mkdir(parents=True, exist_ok=True)

            shared_transfer = {
                "date": "2024-08-15",
                "type": "€ 45M",
                "teams": {
                    "in": {"id": 50, "name": "Manchester City"},
                    "out": {"id": 529, "name": "Barcelona"},
                },
            }
            winter_transfer = {
                "date": "2025-01-20",
                "type": "Loan",
                "teams": {
                    "in": {"id": 529, "name": "Barcelona"},
                    "out": {"id": 541, "name": "Real Madrid"},
                },
            }
            invalid_date_transfer = {
                "date": "invalid-date",
                "type": "Free",
                "teams": {
                    "in": {"id": 50, "name": "Manchester City"},
                    "out": {"id": 157, "name": "Bayern Munich"},
                },
            }

            (raw_dir / "team_50.json").write_text(
                json.dumps(
                    {
                        "response": [
                            {
                                "player": {"id": 1001, "name": "Player One"},
                                "transfers": [shared_transfer, invalid_date_transfer],
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            (raw_dir / "team_529.json").write_text(
                json.dumps(
                    {
                        "response": [
                            {
                                "player": {"id": 1001, "name": "Player One"},
                                "transfers": [shared_transfer],
                            },
                            {
                                "player": {"id": 1002, "name": "Player Two"},
                                "transfers": [winter_transfer],
                            },
                        ]
                    }
                ),
                encoding="utf-8",
            )

            out_csv = tmp_path / "silver" / "club_transfers.csv"
            with mock.patch.object(
                fetch_transfers,
                "load_api_key",
                side_effect=AssertionError("Offline mode must not load API key"),
            ):
                rc = fetch_transfers.main(
                    [
                        "--raw-transfers-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--offline",
                        "--gzip",
                    ]
                )

            self.assertEqual(rc, 0)
            self.assertTrue(out_csv.is_file())
            gz_path = out_csv.with_name("club_transfers.csv.gz")
            self.assertTrue(gz_path.is_file())

            with out_csv.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(reader.fieldnames, fetch_transfers.TRANSFERS_SILVER_COLUMNS)
                rows = list(reader)

            # 4 raw transfers -> 1 duplicate removed -> 3 unique rows
            self.assertEqual(len(rows), 3)
            by_date = {r["transfer_date"]: r for r in rows}

            self.assertEqual(by_date["2024-08-15"]["season_inferred"], "2024")
            self.assertEqual(by_date["2024-08-15"]["player_id"], "1001")
            self.assertEqual(by_date["2024-08-15"]["team_in_id"], "50")
            self.assertEqual(by_date["2024-08-15"]["team_out_id"], "529")

            self.assertEqual(by_date["2025-01-20"]["season_inferred"], "2024")
            self.assertEqual(by_date["2025-01-20"]["player_id"], "1002")
            self.assertEqual(by_date["2025-01-20"]["transfer_type"], "Loan")

            self.assertEqual(by_date["invalid-date"]["season_inferred"], "")

            with gzip.open(gz_path, "rt", encoding="utf-8", newline="") as gz_fh:
                gz_rows = list(csv.DictReader(gz_fh))
            self.assertEqual(len(gz_rows), 3)

    def test_transfers_resumable_plan_restriction_and_circuit_breaker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_csv = _write_coach_silver_csv(
                tmp_path / "silver" / "coach_season_club.csv",
                [
                    {
                        "coach_id_identity": 10,
                        "coach_name_identity": "Coach A",
                        "coach_photo_identity": "",
                        "team_id_identity": 100,
                        "team_name_identity": "Restricted FC",
                        "season_identity": 2024,
                    },
                    {
                        "coach_id_identity": 20,
                        "coach_name_identity": "Coach B",
                        "coach_photo_identity": "",
                        "team_id_identity": 200,
                        "team_name_identity": "Allowed FC",
                        "season_identity": 2024,
                    },
                    {
                        "coach_id_identity": 21,
                        "coach_name_identity": "Coach C",
                        "coach_photo_identity": "",
                        "team_id_identity": 200,
                        "team_name_identity": "Allowed FC",
                        "season_identity": 2025,
                    },
                ],
            )
            raw_dir = tmp_path / "raw_transfers"
            out_csv = tmp_path / "silver" / "club_transfers.csv"
            calls: list[int] = []

            def fake_get(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                self.assertEqual(endpoint, "/transfers")
                tid = int((params or {})["team"])
                calls.append(tid)
                self_client.state.requests_made += 1
                if tid == 100:
                    raise PlanRestrictionError("Plan does not cover team 100.")
                return {
                    "response": [
                        {
                            "player": {"id": 77, "name": "Star Player"},
                            "transfers": [
                                {
                                    "date": "2024-07-10",
                                    "type": "€ 20M",
                                    "teams": {
                                        "in": {"id": 200, "name": "Allowed FC"},
                                        "out": {"id": 300, "name": "Seller FC"},
                                    },
                                }
                            ],
                        }
                    ]
                }

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get),
                mock.patch.object(fetch_transfers, "load_api_key", return_value="test-key"),
            ):
                rc1 = fetch_transfers.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-transfers-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc1, 0)
                self.assertEqual(calls, [100, 200])
                self.assertFalse((raw_dir / "team_100.json").exists())
                self.assertTrue((raw_dir / "team_200.json").is_file())

                # Second run skips team_200.json and only attempts missing team_100
                calls.clear()
                rc2 = fetch_transfers.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-transfers-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(calls, [100])

            # CircuitBreakerOpenError exits cleanly with 0
            def fake_get_cb(self_client: ApiFootballClient, endpoint: str, params: dict | None = None) -> dict:
                raise CircuitBreakerOpenError("Daily quota reached.")

            with (
                mock.patch.object(ApiFootballClient, "get", autospec=True, side_effect=fake_get_cb),
                mock.patch.object(fetch_transfers, "load_api_key", return_value="test-key"),
            ):
                rc_cb = fetch_transfers.main(
                    [
                        "--coach-silver-csv",
                        str(silver_csv),
                        "--raw-transfers-dir",
                        str(raw_dir),
                        "--out-file",
                        str(out_csv),
                        "--delay",
                        "0",
                    ]
                )
                self.assertEqual(rc_cb, 0)


if __name__ == "__main__":
    unittest.main()
