"""Unit tests for the atomic, resumable bulk competition-season harvester."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts import fetch_league_harvest
from scripts.client import (
    ApiFootballClient,
    CircuitBreakerOpenError,
    PlanRestrictionError,
    load_api_key,
)


def _make_players_page(
    league_id: int,
    league_name: str,
    season: int,
    page: int,
    total_pages: int,
    teams: list[tuple[int, str]],
) -> dict:
    response = []
    for idx, (tid, tname) in enumerate(teams, start=1):
        response.append(
            {
                "player": {"id": page * 1000 + idx, "name": f"Player {page}-{idx}"},
                "statistics": [
                    {
                        "team": {"id": tid, "name": tname},
                        "league": {"id": league_id, "name": league_name, "season": season},
                        "games": {"appearences": 20, "minutes": 1500},
                    }
                ],
            }
        )
    return {
        "get": "players",
        "parameters": {"league": str(league_id), "season": str(season), "page": str(page)},
        "errors": [],
        "results": len(response),
        "paging": {"current": page, "total": total_pages},
        "response": response,
    }


def _make_injuries_payload(league_id: int, season: int) -> dict:
    return {
        "get": "injuries",
        "parameters": {"league": str(league_id), "season": str(season)},
        "errors": [],
        "results": 1,
        "response": [
            {
                "player": {"id": 1001, "name": "Player 1-1", "reason": "Muscle Injury"},
                "team": {"id": 529, "name": "Barcelona"},
                "fixture": {"id": 9001, "date": f"{season}-10-01T19:00:00+00:00"},
            }
        ],
    }


def _make_team_stats_payload(team_id: int, team_name: str, league_id: int, season: int) -> dict:
    return {
        "get": "teams/statistics",
        "parameters": {"team": str(team_id), "league": str(league_id), "season": str(season)},
        "errors": [],
        "results": 1,
        "response": {
            "league": {"id": league_id, "season": season},
            "team": {"id": team_id, "name": team_name},
            "fixtures": {"played": {"total": 38}, "wins": {"total": 25}},
        },
    }


def _write_test_config(path: Path, competitions: list[dict], default_last_n: int = 6) -> Path:
    path.write_text(
        json.dumps(
            {"default_last_n_seasons": default_last_n, "competitions": competitions},
            indent=2,
        ),
        encoding="utf-8",
    )
    return path


class TestClientUpdates(unittest.TestCase):
    def test_load_api_key_checks_both_env_vars_and_dotenv(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dotenv = Path(tmp) / ".env"
            dotenv.write_text('API_FOOTBALL_API_KEY="pro-key-dotenv"\n', encoding="utf-8")
            with mock.patch.dict("os.environ", {}, clear=True):
                self.assertEqual(load_api_key(dotenv_path=dotenv), "pro-key-dotenv")

            with mock.patch.dict("os.environ", {"API_FOOTBALL_API_KEY": "pro-key-env"}, clear=True):
                self.assertEqual(load_api_key(dotenv_path=dotenv), "pro-key-env")

            with mock.patch.dict("os.environ", {"API_FOOTBALL_KEY": "legacy-key-env"}, clear=True):
                self.assertEqual(load_api_key(dotenv_path=dotenv), "legacy-key-env")

    def test_min_remaining_day_and_minute_limit_pause(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = ApiFootballClient(
                api_key="test-key",
                cache_dir=Path(tmp),
                use_cache=False,
                min_remaining_day=50,
            )
            client.state.remaining_day = 50
            with self.assertRaises(CircuitBreakerOpenError):
                client.get_league_players_page(league_id=140, season=2024, page=1)
            self.assertTrue(client.state.circuit_open)

            # Verify remaining_min <= 2 triggers clean pause
            client2 = ApiFootballClient(
                api_key="test-key",
                cache_dir=Path(tmp),
                use_cache=False,
                wait_on_minute_limit=True,
                min_remaining_day=50,
            )
            client2.state.remaining_day = 500
            client2.state.remaining_min = 2
            ok_body = json.dumps({"response": [], "paging": {"current": 1, "total": 1}}).encode("utf-8")
            headers = {"x-ratelimit-remaining": "299", "x-ratelimit-requests-remaining": "499"}
            with (
                mock.patch("scripts.client.time.sleep") as mock_sleep,
                mock.patch.object(client2, "_http_get", return_value=(200, headers, ok_body)),
            ):
                client2.get_league_players_page(league_id=140, season=2024, page=1)
            mock_sleep.assert_called_once()
            sleep_arg = mock_sleep.call_args[0][0]
            self.assertGreaterEqual(sleep_arg, 1.0)
            self.assertLessEqual(sleep_arg, 62.0)


class TestLeagueHarvest(unittest.TestCase):
    def test_full_harvest_atomic_layout_and_second_run_zero_api_calls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw"
            cfg_path = _write_test_config(
                tmp_path / "competitions.json",
                [{"id": 140, "name": "La Liga", "country": "Spain", "type": "League", "tier": "top_5_europe"}],
            )

            page1 = _make_players_page(140, "La Liga", 2024, 1, 2, [(529, "Barcelona")])
            page2 = _make_players_page(140, "La Liga", 2024, 2, 2, [(541, "Real Madrid")])
            injuries = _make_injuries_payload(140, 2024)
            team_529 = _make_team_stats_payload(529, "Barcelona", 140, 2024)
            team_541 = _make_team_stats_payload(541, "Real Madrid", 140, 2024)

            calls: list[tuple[str, tuple]] = []

            def fake_players_page(self_client, league_id: int, season: int, page: int = 1):
                calls.append(("players", (league_id, season, page)))
                self_client.state.requests_made += 1
                self_client.state.remaining_day = 7000 - self_client.state.requests_made
                return page1 if page == 1 else page2

            def fake_injuries(self_client, league_id: int, season: int):
                calls.append(("injuries", (league_id, season)))
                self_client.state.requests_made += 1
                self_client.state.remaining_day = 7000 - self_client.state.requests_made
                return injuries

            def fake_team_stats(self_client, team_id: int, league_id: int, season: int):
                calls.append(("team_stats", (team_id, league_id, season)))
                self_client.state.requests_made += 1
                self_client.state.remaining_day = 7000 - self_client.state.requests_made
                return team_529 if team_id == 529 else team_541

            with (
                mock.patch.object(fetch_league_harvest, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_league_players_page", fake_players_page),
                mock.patch.object(ApiFootballClient, "get_league_injuries", fake_injuries),
                mock.patch.object(ApiFootballClient, "get_team_statistics_raw", fake_team_stats),
            ):
                rc1 = fetch_league_harvest.main(
                    [
                        "--config", str(cfg_path),
                        "--raw-dir", str(raw_dir),
                        "--seasons", "2024",
                        "--delay", "0",
                    ]
                )
                self.assertEqual(rc1, 0)

                league_dir = raw_dir / "season=2024" / "league=140_la-liga"
                self.assertTrue((league_dir / "players_pages" / "page_001.json").is_file())
                self.assertTrue((league_dir / "players_pages" / "page_002.json").is_file())
                self.assertTrue((league_dir / "injuries.json").is_file())
                self.assertTrue((league_dir / "club=529_barcelona" / "team_statistics.json").is_file())
                self.assertTrue((league_dir / "club=541_real-madrid" / "team_statistics.json").is_file())
                self.assertTrue((league_dir / "_harvest_complete.json").is_file())

                # Ensure compact JSON and no leftover .tmp files
                raw_text = (league_dir / "players_pages" / "page_001.json").read_text(encoding="utf-8")
                self.assertNotIn("\n", raw_text)
                self.assertEqual(list(league_dir.rglob("*.tmp")), [])

                # 2 pages + 1 injuries + 2 teams = 5 calls
                self.assertEqual(len(calls), 5)

                # Second run must skip with 0 API calls
                calls.clear()
                rc2 = fetch_league_harvest.main(
                    [
                        "--config", str(cfg_path),
                        "--raw-dir", str(raw_dir),
                        "--seasons", "2024",
                        "--delay", "0",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(calls, [])

    def test_partial_resume_skips_existing_pages_and_clubs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw"
            cfg_path = _write_test_config(
                tmp_path / "competitions.json",
                [{"id": 140, "name": "La Liga", "country": "Spain", "type": "League", "tier": "top_5_europe"}],
            )

            page1 = _make_players_page(140, "La Liga", 2024, 1, 2, [(529, "Barcelona")])
            page2 = _make_players_page(140, "La Liga", 2024, 2, 2, [(541, "Real Madrid")])
            injuries = _make_injuries_payload(140, 2024)
            team_529 = _make_team_stats_payload(529, "Barcelona", 140, 2024)
            team_541 = _make_team_stats_payload(541, "Real Madrid", 140, 2024)

            # Pre-seed partial harvest: page_001.json and club=529_barcelona/team_statistics.json already exist
            league_dir = raw_dir / "season=2024" / "league=140_la-liga"
            fetch_league_harvest.atomic_write_json(league_dir / "players_pages" / "page_001.json", page1)
            fetch_league_harvest.atomic_write_json(
                league_dir / "club=529_barcelona" / "team_statistics.json",
                team_529,
            )

            calls: list[tuple[str, tuple]] = []

            def fake_players_page(self_client, league_id: int, season: int, page: int = 1):
                calls.append(("players", (league_id, season, page)))
                self_client.state.requests_made += 1
                return page2 if page == 2 else page1

            def fake_injuries(self_client, league_id: int, season: int):
                calls.append(("injuries", (league_id, season)))
                self_client.state.requests_made += 1
                return injuries

            def fake_team_stats(self_client, team_id: int, league_id: int, season: int):
                calls.append(("team_stats", (team_id, league_id, season)))
                self_client.state.requests_made += 1
                return team_541 if team_id == 541 else team_529

            with (
                mock.patch.object(fetch_league_harvest, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_league_players_page", fake_players_page),
                mock.patch.object(ApiFootballClient, "get_league_injuries", fake_injuries),
                mock.patch.object(ApiFootballClient, "get_team_statistics_raw", fake_team_stats),
            ):
                rc = fetch_league_harvest.main(
                    [
                        "--config", str(cfg_path),
                        "--raw-dir", str(raw_dir),
                        "--seasons", "2024",
                        "--delay", "0",
                    ]
                )
                self.assertEqual(rc, 0)

            # Must ONLY fetch page 2, injuries, and club 541 (NOT page 1 or club 529)
            self.assertEqual(
                calls,
                [
                    ("players", (140, 2024, 2)),
                    ("injuries", (140, 2024)),
                    ("team_stats", (541, 140, 2024)),
                ],
            )
            self.assertTrue((league_dir / "players_pages" / "page_002.json").is_file())
            self.assertTrue((league_dir / "injuries.json").is_file())
            self.assertTrue((league_dir / "club=541_real-madrid" / "team_statistics.json").is_file())
            self.assertTrue((league_dir / "_harvest_complete.json").is_file())

    def test_circuit_breaker_exits_zero_without_complete_marker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw"
            cfg_path = _write_test_config(
                tmp_path / "competitions.json",
                [
                    {"id": 140, "name": "La Liga", "country": "Spain", "type": "League", "tier": "top_5_europe"},
                    {"id": 39, "name": "Premier League", "country": "England", "type": "League", "tier": "top_5_europe"},
                ],
            )

            page1 = _make_players_page(140, "La Liga", 2024, 1, 2, [(529, "Barcelona")])

            def fake_players_page(self_client, league_id: int, season: int, page: int = 1):
                if page == 1:
                    self_client.state.requests_made += 1
                    self_client.state.remaining_day = 50
                    return page1
                raise CircuitBreakerOpenError("Daily quota safety margin reached (remaining_day=50 <= 50).")

            with (
                mock.patch.object(fetch_league_harvest, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_league_players_page", fake_players_page),
            ):
                rc = fetch_league_harvest.main(
                    [
                        "--config", str(cfg_path),
                        "--raw-dir", str(raw_dir),
                        "--seasons", "2024",
                        "--delay", "0",
                        "--daily-reserve", "50",
                    ]
                )

            self.assertEqual(rc, 0)
            league_dir = raw_dir / "season=2024" / "league=140_la-liga"
            # page_001 was saved atomically before circuit breaker tripped on page_002
            self.assertTrue((league_dir / "players_pages" / "page_001.json").is_file())
            self.assertFalse((league_dir / "players_pages" / "page_002.json").is_file())
            # Incomplete league must NOT have _harvest_complete.json
            self.assertFalse((league_dir / "_harvest_complete.json").is_file())

    def test_plan_restriction_skips_season_and_continues(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw"
            cfg_path = _write_test_config(
                tmp_path / "competitions.json",
                [{"id": 140, "name": "La Liga", "country": "Spain", "type": "League", "tier": "top_5_europe"}],
            )

            page_2024 = _make_players_page(140, "La Liga", 2024, 1, 1, [(529, "Barcelona")])
            inj_2024 = _make_injuries_payload(140, 2024)
            team_2024 = _make_team_stats_payload(529, "Barcelona", 140, 2024)

            def fake_players_page(self_client, league_id: int, season: int, page: int = 1):
                if season == 2021:
                    raise PlanRestrictionError("Plan does not cover 2021.")
                self_client.state.requests_made += 1
                return page_2024

            with (
                mock.patch.object(fetch_league_harvest, "load_api_key", return_value="dummy-key"),
                mock.patch.object(ApiFootballClient, "get_league_players_page", fake_players_page),
                mock.patch.object(ApiFootballClient, "get_league_injuries", return_value=inj_2024),
                mock.patch.object(ApiFootballClient, "get_team_statistics_raw", return_value=team_2024),
            ):
                rc = fetch_league_harvest.main(
                    [
                        "--config", str(cfg_path),
                        "--raw-dir", str(raw_dir),
                        "--seasons", "2021,2024",
                        "--delay", "0",
                    ]
                )

            self.assertEqual(rc, 0)
            self.assertFalse((raw_dir / "season=2021" / "league=140_la-liga" / "_harvest_complete.json").is_file())
            self.assertTrue((raw_dir / "season=2024" / "league=140_la-liga" / "_harvest_complete.json").is_file())


if __name__ == "__main__":
    unittest.main()
