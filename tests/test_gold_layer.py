"""Unit tests for scripts/build_gold_layer.py (Silver -> Gold analytical pipeline)."""

from __future__ import annotations

import csv
import gzip
import math
import tempfile
import unittest
from pathlib import Path
from typing import Any

from scripts.aggregator import BY_SEASON_COLUMNS
from scripts.build_gold_layer import (
    COHORT_CONTROL_COLUMNS,
    GOLD_STANDARDIZED_METRICS,
    INVERTED_METRICS,
    build_gold_columns,
    build_gold_layer,
    compute_cohort_stats,
    compute_midpoint_percentile,
    compute_z_score,
    invert_metric,
    main,
)


def _make_silver_row(overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    """Create a complete 102-column Silver row with sensible defaults."""
    row: dict[str, Any] = {col: "" for col in BY_SEASON_COLUMNS}
    defaults: dict[str, Any] = {
        "record_id_identity": "1_2025_529",
        "record_label_identity": "Player | Team (2025)",
        "player_id_identity": "1",
        "player_name_identity": "Test Player",
        "position_identity": "Midfielder",
        "season_identity": "2025",
        "team_id_identity": "529",
        "team_name_identity": "FC Test",
        "primary_league_identity": "La Liga",
        "primary_league_id_identity": "140",
        "primary_league_country_identity": "Spain",
        "minutes_participation": "900",
        "rating_weighted_participation": "7.0",
        "lineup_rate_pct_participation": "80.0",
        "goals_p90_offensive": "0.2",
        "assists_p90_offensive": "0.2",
        "ga_p90_offensive": "0.4",
        "shots_total_p90_offensive": "1.5",
        "shots_on_p90_offensive": "0.7",
        "shot_accuracy_pct_offensive": "46.7",
        "passes_total_p90_offensive": "50.0",
        "passes_key_p90_offensive": "1.5",
        "dribbles_success_p90_offensive": "1.2",
        "dribble_success_pct_offensive": "60.0",
        "fouls_drawn_p90_offensive": "1.5",
        "penalties_missed_offensive": "0",
        "tackles_total_p90_defensive": "2.0",
        "blocks_p90_defensive": "0.3",
        "interceptions_p90_defensive": "1.0",
        "defensive_actions_p90_defensive": "3.3",
        "duels_won_p90_defensive": "5.0",
        "duels_won_pct_defensive": "55.0",
        "dribbled_past_p90_defensive": "1.0",
        "fouls_committed_p90_defensive": "1.2",
        "yellow_cards_p90_defensive": "0.2",
        "goals_conceded_p90_defensive": "",
        "saves_p90_defensive": "",
        "availability_rate_pct_availability": "90.0",
        "minutes_share_pct_club_share": "75.0",
        "ga_share_pct_club_share": "15.0",
    }
    row.update(defaults)
    if overrides:
        row.update(overrides)
    return row


def _write_silver_csv(path: Path, rows: list[dict[str, Any]], gzipped: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if gzipped:
        with gzip.open(path, mode="wt", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=BY_SEASON_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
    else:
        with path.open(mode="w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=BY_SEASON_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)


def _read_csv_rows(path: Path, gzipped: bool = False) -> tuple[list[str], list[dict[str, str]]]:
    if gzipped:
        with gzip.open(path, mode="rt", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            return list(reader.fieldnames or []), list(reader)
    with path.open(mode="r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        return list(reader.fieldnames or []), list(reader)


class TestGoldMathPrimitives(unittest.TestCase):
    def test_invert_metric_signs_zero_and_none(self) -> None:
        self.assertEqual(invert_metric(0.5), -0.5)
        self.assertEqual(invert_metric(-1.25), 1.25)

        zero_res = invert_metric(0)
        self.assertEqual(zero_res, 0.0)
        assert zero_res is not None
        self.assertGreater(math.copysign(1.0, zero_res), 0.0)
        self.assertEqual(str(zero_res), "0.0")

        zero_float_res = invert_metric(0.0)
        self.assertEqual(zero_float_res, 0.0)
        assert zero_float_res is not None
        self.assertGreater(math.copysign(1.0, zero_float_res), 0.0)

        self.assertIsNone(invert_metric(None))

    def test_exact_z_score_and_midpoint_empirical_percentile(self) -> None:
        # Values: [10, 20, 20, 30] -> mean = 20.0, variance = (100+0+0+100)/4 = 50, pstdev = sqrt(50)
        stats = compute_cohort_stats([30.0, 10.0, 20.0, 20.0])
        expected_pstdev = math.sqrt(50.0)

        self.assertAlmostEqual(stats.mean, 20.0, places=10)
        self.assertAlmostEqual(stats.pstdev, expected_pstdev, places=10)

        self.assertEqual(compute_z_score(10.0, stats), round(-10.0 / expected_pstdev, 4))
        self.assertEqual(compute_z_score(20.0, stats), 0.0)
        self.assertEqual(compute_z_score(30.0, stats), round(10.0 / expected_pstdev, 4))

        # Midpoint empirical percentiles:
        # 10 -> lo=0, hi=1 -> (0 + 0.5)/4 * 100 = 12.5
        # 20 -> lo=1, hi=3 -> (1 + 1.0)/4 * 100 = 50.0
        # 30 -> lo=3, hi=4 -> (3 + 0.5)/4 * 100 = 87.5
        self.assertEqual(compute_midpoint_percentile(10.0, stats), 12.5)
        self.assertEqual(compute_midpoint_percentile(20.0, stats), 50.0)
        self.assertEqual(compute_midpoint_percentile(30.0, stats), 87.5)

    def test_constant_distribution_returns_zero_z_and_fifty_pct(self) -> None:
        stats = compute_cohort_stats([5.0, 5.0, 5.0, 5.0, 5.0])
        self.assertEqual(stats.pstdev, 0.0)
        self.assertEqual(compute_z_score(5.0, stats), 0.0)
        self.assertEqual(compute_midpoint_percentile(5.0, stats), 50.0)

    def test_gold_schema_is_exact_218_columns(self) -> None:
        cols = build_gold_columns(list(BY_SEASON_COLUMNS))
        self.assertEqual(len(BY_SEASON_COLUMNS), 102)
        self.assertEqual(len(COHORT_CONTROL_COLUMNS), 3)
        self.assertEqual(len(INVERTED_METRICS), 5)
        self.assertEqual(len(GOLD_STANDARDIZED_METRICS), 27)
        self.assertEqual(len(cols), 218)
        self.assertEqual(len(set(cols)), 218)


class TestBuildGoldLayerPipeline(unittest.TestCase):
    def test_unqualified_rows_preserved_with_empty_z_pct_and_inv_populated(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_path = tmp_path / "silver.csv"
            gold_path = tmp_path / "gold.csv"

            rows: list[dict[str, Any]] = []
            # 15 qualified midfielders in La Liga (140)
            for i in range(15):
                rows.append(
                    _make_silver_row(
                        {
                            "record_id_identity": f"q_{i}",
                            "player_id_identity": str(i + 1),
                            "minutes_participation": "900",
                            "goals_p90_offensive": str(round(0.1 * (i + 1), 2)),
                            "fouls_committed_p90_defensive": "0.5",
                            "penalties_missed_offensive": "0",
                        }
                    )
                )
            # 1 unqualified midfielder (<600 min) + 1 with missing minutes
            rows.append(
                _make_silver_row(
                    {
                        "record_id_identity": "unq_low",
                        "player_id_identity": "100",
                        "minutes_participation": "599",
                        "goals_p90_offensive": "2.0",
                        "fouls_committed_p90_defensive": "0.5",
                        "penalties_missed_offensive": "0",
                        "goals_conceded_p90_defensive": "",
                    }
                )
            )
            rows.append(
                _make_silver_row(
                    {
                        "record_id_identity": "unq_none",
                        "player_id_identity": "101",
                        "minutes_participation": "",
                        "fouls_committed_p90_defensive": "1.0",
                    }
                )
            )

            _write_silver_csv(silver_path, rows)
            summary = build_gold_layer(
                silver_file=silver_path,
                out_file=gold_path,
                min_minutes=600,
                min_cohort=15,
            )

            self.assertEqual(summary.total_rows, 17)
            self.assertEqual(summary.qualified_rows, 15)
            self.assertEqual(summary.total_columns, 218)

            header, out_rows = _read_csv_rows(gold_path)
            self.assertEqual(len(header), 218)
            by_id = {r["record_id_identity"]: r for r in out_rows}

            unq = by_id["unq_low"]
            self.assertEqual(unq["is_qualified_sample_gold"], "False")
            self.assertEqual(unq["league_cohort_size_gold"], "15")
            self.assertEqual(unq["global_cohort_size_gold"], "15")
            self.assertEqual(unq["fouls_committed_p90_inv_defensive"], "-0.5")
            self.assertEqual(unq["penalties_missed_inv_offensive"], "0.0")
            self.assertEqual(unq["goals_conceded_p90_inv_defensive"], "")
            self.assertEqual(unq["goals_p90_offensive_z_league"], "")
            self.assertEqual(unq["goals_p90_offensive_pctl_league"], "")
            self.assertEqual(unq["goals_p90_offensive_z_global"], "")
            self.assertEqual(unq["goals_p90_offensive_pctl_global"], "")

            unq_none = by_id["unq_none"]
            self.assertEqual(unq_none["is_qualified_sample_gold"], "False")
            self.assertEqual(unq_none["goals_p90_offensive_z_global"], "")

            # Qualified row has populated league and global Z/pct
            q0 = by_id["q_0"]
            self.assertEqual(q0["is_qualified_sample_gold"], "True")
            self.assertNotEqual(q0["goals_p90_offensive_z_league"], "")
            self.assertNotEqual(q0["goals_p90_offensive_pctl_league"], "")
            self.assertNotEqual(q0["goals_p90_offensive_z_global"], "")
            self.assertNotEqual(q0["goals_p90_offensive_pctl_global"], "")

    def test_small_league_cohort_leaves_league_empty_but_computes_global(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_path = tmp_path / "silver.csv"
            gold_path = tmp_path / "gold.csv"

            rows: list[dict[str, Any]] = []
            # 5 qualified midfielders in League A (140) -> < 15
            for i in range(5):
                rows.append(
                    _make_silver_row(
                        {
                            "record_id_identity": f"la_{i}",
                            "player_id_identity": str(i + 1),
                            "primary_league_id_identity": "140",
                            "goals_p90_offensive": str(round(0.1 * (i + 1), 2)),
                        }
                    )
                )
            # 12 qualified midfielders in League B (39) -> < 15, but global = 17 >= 15
            for i in range(12):
                rows.append(
                    _make_silver_row(
                        {
                            "record_id_identity": f"pl_{i}",
                            "player_id_identity": str(100 + i),
                            "primary_league_identity": "Premier League",
                            "primary_league_id_identity": "39",
                            "goals_p90_offensive": str(round(0.05 * (i + 1), 2)),
                        }
                    )
                )

            _write_silver_csv(silver_path, rows)
            build_gold_layer(
                silver_file=silver_path,
                out_file=gold_path,
                min_minutes=600,
                min_cohort=15,
            )

            _, out_rows = _read_csv_rows(gold_path)
            by_id = {r["record_id_identity"]: r for r in out_rows}

            la0 = by_id["la_0"]
            self.assertEqual(la0["is_qualified_sample_gold"], "True")
            self.assertEqual(la0["league_cohort_size_gold"], "5")
            self.assertEqual(la0["global_cohort_size_gold"], "17")
            self.assertEqual(la0["goals_p90_offensive_z_league"], "")
            self.assertEqual(la0["goals_p90_offensive_pctl_league"], "")
            self.assertNotEqual(la0["goals_p90_offensive_z_global"], "")
            self.assertNotEqual(la0["goals_p90_offensive_pctl_global"], "")

    def test_null_values_ignored_and_not_zero_filled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_path = tmp_path / "silver.csv"
            gold_path = tmp_path / "gold.csv"

            rows: list[dict[str, Any]] = []
            # 15 qualified players with non-null goals_p90 = 1.0..15.0,
            # plus 5 qualified players with NULL goals_p90 (must NOT be treated as 0!)
            # Also for saves_p90_defensive, only 14 have non-null values -> must NOT compute Z/pct!
            for i in range(20):
                goals_val = str(float(i + 1)) if i < 15 else ""
                saves_val = str(float(i + 1)) if i < 14 else ""
                rows.append(
                    _make_silver_row(
                        {
                            "record_id_identity": f"p_{i}",
                            "player_id_identity": str(i + 1),
                            "goals_p90_offensive": goals_val,
                            "saves_p90_defensive": saves_val,
                        }
                    )
                )

            _write_silver_csv(silver_path, rows)
            build_gold_layer(
                silver_file=silver_path,
                out_file=gold_path,
                min_minutes=600,
                min_cohort=15,
            )

            _, out_rows = _read_csv_rows(gold_path)
            by_id = {r["record_id_identity"]: r for r in out_rows}

            # Cohort size is 20 qualified players
            self.assertEqual(by_id["p_0"]["league_cohort_size_gold"], "20")

            # For goals_p90 (15 non-null values: 1..15, mean=8.0):
            # p_7 has value 8.0 -> exact Z=0.0, pct=50.0 (proves the 5 NULLs were NOT zero-filled!)
            self.assertEqual(by_id["p_7"]["goals_p90_offensive_z_league"], "0.0")
            self.assertEqual(by_id["p_7"]["goals_p90_offensive_pctl_league"], "50.0")

            # NULL player stays NULL in output
            self.assertEqual(by_id["p_15"]["goals_p90_offensive_z_league"], "")
            self.assertEqual(by_id["p_15"]["goals_p90_offensive_pctl_league"], "")
            self.assertEqual(by_id["p_15"]["goals_p90_offensive_z_global"], "")
            self.assertEqual(by_id["p_15"]["goals_p90_offensive_pctl_global"], "")

            # saves_p90 had only 14 non-null values (< 15), so even non-null rows get empty Z/pct
            self.assertEqual(by_id["p_0"]["saves_p90_defensive_z_league"], "")
            self.assertEqual(by_id["p_0"]["saves_p90_defensive_pctl_league"], "")
            self.assertEqual(by_id["p_0"]["saves_p90_defensive_z_global"], "")
            self.assertEqual(by_id["p_0"]["saves_p90_defensive_pctl_global"], "")

    def test_gzip_input_and_gzip_output_via_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            silver_gz = tmp_path / "player_season_club.csv.gz"
            gold_csv = tmp_path / "player_season_club_gold.csv"
            gold_gz = tmp_path / "player_season_club_gold.csv.gz"

            rows = [
                _make_silver_row(
                    {
                        "record_id_identity": f"r_{i}",
                        "player_id_identity": str(i + 1),
                        "goals_p90_offensive": str(round(0.1 * i, 2)),
                    }
                )
                for i in range(16)
            ]
            _write_silver_csv(silver_gz, rows, gzipped=True)

            exit_code = main(
                [
                    "--silver-file",
                    str(silver_gz),
                    "--out-file",
                    str(gold_csv),
                    "--min-minutes",
                    "600",
                    "--min-cohort",
                    "15",
                    "--gzip",
                ]
            )
            self.assertEqual(exit_code, 0)
            self.assertTrue(gold_csv.is_file())
            self.assertTrue(gold_gz.is_file())

            h_plain, rows_plain = _read_csv_rows(gold_csv, gzipped=False)
            h_gz, rows_gz = _read_csv_rows(gold_gz, gzipped=True)
            self.assertEqual(h_plain, h_gz)
            self.assertEqual(len(h_gz), 218)
            self.assertEqual(rows_plain, rows_gz)


if __name__ == "__main__":
    unittest.main()
