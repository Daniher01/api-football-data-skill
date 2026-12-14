"""Unit tests for the Gold Top-10 Player Similarity pipeline (pure stdlib)."""

from __future__ import annotations

import csv
import gzip
import tempfile
import unittest
from pathlib import Path

from scripts.build_similarity_top10 import (
    GOALKEEPER_FEATURES,
    OUTFIELD_FEATURES,
    OUTPUT_COLUMNS,
    build_similarity_top10,
    strip_domain_suffix,
)


ALL_TEST_COLUMNS: list[str] = [
    "record_id_identity",
    "record_label_identity",
    "player_id_identity",
    "player_name_identity",
    "team_name_identity",
    "position_identity",
    "season_identity",
    "is_current_season_identity",
    "last_season_seen_identity",
    "minutes_participation",
    "league_avg_elo_elo",
    "is_qualified_sample_gold",
    *dict.fromkeys([*OUTFIELD_FEATURES, *GOALKEEPER_FEATURES]),
]


def _make_row(
    *,
    record_id: str,
    player_id: str,
    player_name: str,
    team_name: str,
    position: str,
    season: int,
    last_season_seen: int,
    is_current_season: bool = False,
    minutes: int = 2000,
    league_avg_elo: float | None = 1650.0,
    is_qualified: bool = True,
    features: dict[str, float | None] | None = None,
) -> dict[str, object]:
    row: dict[str, object] = {col: "" for col in ALL_TEST_COLUMNS}
    row.update(
        {
            "record_id_identity": record_id,
            "record_label_identity": f"{player_name} | {team_name} | {season}",
            "player_id_identity": player_id,
            "player_name_identity": player_name,
            "team_name_identity": team_name,
            "position_identity": position,
            "season_identity": season,
            "is_current_season_identity": is_current_season,
            "last_season_seen_identity": last_season_seen,
            "minutes_participation": minutes,
            "league_avg_elo_elo": "" if league_avg_elo is None else league_avg_elo,
            "is_qualified_sample_gold": is_qualified,
        }
    )
    if features:
        for k, v in features.items():
            row[k] = "" if v is None else v
    return row


def _outfield_profile(
    *,
    attacking: float = 0.0,
    playmaking: float = 0.0,
    defending: float = 0.0,
    discipline: float = 0.0,
) -> dict[str, float]:
    """Build a complete 18-feature outfield profile from 4 tactical axes."""
    return {
        "goals_p90_offensive": 0.1 + 0.5 * attacking,
        "assists_p90_offensive": 0.1 + 0.3 * playmaking + 0.1 * attacking,
        "shots_total_p90_offensive": 1.0 + 2.0 * attacking,
        "shots_on_p90_offensive": 0.4 + 1.0 * attacking,
        "shot_accuracy_pct_offensive": 35.0 + 15.0 * attacking,
        "passes_total_p90_offensive": 40.0 + 40.0 * playmaking,
        "passes_key_p90_offensive": 0.8 + 2.0 * playmaking,
        "dribbles_success_p90_offensive": 0.8 + 1.2 * attacking + 0.5 * playmaking,
        "dribble_success_pct_offensive": 50.0 + 10.0 * playmaking,
        "fouls_drawn_p90_offensive": 1.0 + 0.8 * playmaking,
        "tackles_total_p90_defensive": 1.0 + 2.0 * defending,
        "blocks_p90_defensive": 0.3 + 1.0 * defending,
        "interceptions_p90_defensive": 0.8 + 1.5 * defending,
        "duels_won_p90_defensive": 4.0 + 3.0 * defending,
        "duels_won_pct_defensive": 50.0 + 12.0 * defending,
        "dribbled_past_p90_inv_defensive": -1.2 + 0.6 * discipline,
        "fouls_committed_p90_inv_defensive": -1.3 + 0.6 * discipline,
        "yellow_cards_p90_inv_defensive": -0.25 + 0.15 * discipline,
    }


def _gk_profile(
    *,
    shot_stopping: float = 0.0,
    distribution: float = 0.0,
) -> dict[str, float]:
    return {
        "saves_p90_defensive": 2.5 + 1.5 * shot_stopping,
        "goals_conceded_p90_inv_defensive": -1.3 + 0.5 * shot_stopping,
        "passes_total_p90_offensive": 25.0 + 15.0 * distribution,
        "rating_weighted_participation": 6.8 + 0.4 * shot_stopping,
        "clean_sheet_pct_club_context": 30.0 + 15.0 * shot_stopping,
        "availability_rate_pct_availability": 85.0 + 10.0 * distribution,
    }


def _write_csv(path: Path, rows: list[dict[str, object]], *, gzipped: bool = False) -> None:
    if gzipped:
        with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=ALL_TEST_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
    else:
        with path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=ALL_TEST_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)


def _read_similarity_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


class TestSimilarityTop10(unittest.TestCase):
    def test_strip_domain_suffix(self) -> None:
        self.assertEqual(strip_domain_suffix("passes_key_p90_offensive"), "passes_key_p90")
        self.assertEqual(
            strip_domain_suffix("goals_conceded_p90_inv_defensive"),
            "goals_conceded_p90_inv",
        )
        self.assertEqual(strip_domain_suffix("clean_sheet_pct_club_context"), "clean_sheet_pct")
        self.assertEqual(
            strip_domain_suffix("availability_rate_pct_availability"),
            "availability_rate_pct",
        )

    def test_cross_position_outfield_and_goalkeeper_isolation(self) -> None:
        rows = [
            # Inverted full-back (Defender) with strong playmaking profile
            _make_row(
                record_id="p1_c1_2025",
                player_id="1",
                player_name="Hybrid FB",
                team_name="Club A",
                position="Defender",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                league_avg_elo=1700.0,
                features=_outfield_profile(playmaking=2.0, defending=0.3, attacking=0.2, discipline=0.8),
            ),
            # Playmaking Midfielder with nearly identical profile
            _make_row(
                record_id="p2_c2_2025",
                player_id="2",
                player_name="Deep Playmaker",
                team_name="Club B",
                position="Midfielder",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                league_avg_elo=1750.5,
                features=_outfield_profile(playmaking=1.95, defending=0.35, attacking=0.2, discipline=0.75),
            ),
            # Pure stopper Defender (very different from Hybrid FB)
            _make_row(
                record_id="p3_c3_2025",
                player_id="3",
                player_name="Classic Stopper",
                team_name="Club C",
                position="Defender",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                league_avg_elo=1600.0,
                features=_outfield_profile(playmaking=-1.0, defending=2.2, attacking=-0.8, discipline=-0.5),
            ),
            # Striker (Attacker)
            _make_row(
                record_id="p4_c4_2025",
                player_id="4",
                player_name="Target Striker",
                team_name="Club D",
                position="Attacker",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                league_avg_elo=1680.0,
                features=_outfield_profile(playmaking=-0.4, defending=-1.2, attacking=2.5, discipline=0.0),
            ),
            # Two Goalkeepers (must be strictly isolated in goalkeeper pool)
            _make_row(
                record_id="gk1_c1_2025",
                player_id="101",
                player_name="Sweeper GK 1",
                team_name="Club A",
                position="Goalkeeper",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                features=_gk_profile(shot_stopping=1.0, distribution=2.0),
            ),
            _make_row(
                record_id="gk2_c2_2025",
                player_id="102",
                player_name="Sweeper GK 2",
                team_name="Club B",
                position="Goalkeeper",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                features=_gk_profile(shot_stopping=0.9, distribution=1.9),
            ),
            _make_row(
                record_id="gk3_c3_2025",
                player_id="103",
                player_name="Shot Stopper GK",
                team_name="Club C",
                position="Goalkeeper",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                features=_gk_profile(shot_stopping=2.0, distribution=-1.5),
            ),
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            gold_path = tmp / "gold.csv.gz"
            out_path = tmp / "sim.csv"
            _write_csv(gold_path, rows, gzipped=True)

            summary = build_similarity_top10(
                gold_file=gold_path,
                out_file=out_path,
                top_k=2,
                write_gzip=True,
                force_stdlib=True,
            )

            self.assertEqual(summary.backend, "stdlib")
            self.assertEqual(summary.active_season, 2025)
            self.assertEqual(summary.outfield_targets, 4)
            self.assertEqual(summary.goalkeeper_targets, 3)
            self.assertIsNotNone(summary.gzip_file)
            assert summary.gzip_file is not None
            self.assertTrue(summary.gzip_file.exists())

            out_rows = _read_similarity_rows(out_path)
            self.assertEqual(tuple(out_rows[0].keys()), OUTPUT_COLUMNS)

            # Hybrid FB (Defender) must match Deep Playmaker (Midfielder) at rank 1
            fb_hist = [
                r for r in out_rows
                if r["target_record_id"] == "p1_c1_2025" and r["scope"] == "historical"
            ]
            self.assertEqual(len(fb_hist), 2)
            self.assertEqual(fb_hist[0]["pool"], "outfield")
            self.assertEqual(fb_hist[0]["rank"], "1")
            self.assertEqual(fb_hist[0]["similar_record_id"], "p2_c2_2025")
            self.assertEqual(fb_hist[0]["similar_position"], "Midfielder")
            self.assertEqual(fb_hist[0]["league_elo_gap"], "50.5")
            self.assertTrue(float(fb_hist[0]["similarity_pct"]) > 95.0)
            self.assertEqual(len(fb_hist[0]["top_3_closest_metrics"].split(";")), 3)
            self.assertEqual(len(fb_hist[0]["top_2_diff_metrics"].split(";")), 2)

            # Goalkeeper pool isolation: no outfield player ever matches GK and vice versa
            for r in out_rows:
                if r["pool"] == "outfield":
                    self.assertNotEqual(r["similar_position"], "Goalkeeper")
                else:
                    self.assertEqual(r["pool"], "goalkeeper")
                    self.assertEqual(r["similar_position"], "Goalkeeper")

            gk1_hist = [
                r for r in out_rows
                if r["target_record_id"] == "gk1_c1_2025" and r["scope"] == "historical"
            ]
            self.assertEqual(gk1_hist[0]["similar_record_id"], "gk2_c2_2025")

    def test_self_exclusion_historical_dedup_and_current_scope(self) -> None:
        rows = [
            # Target player (retired in 2023) with 2 seasons of its own
            _make_row(
                record_id="kroos_2023",
                player_id="752",
                player_name="T. Kroos",
                team_name="Real Madrid",
                position="Midfielder",
                season=2023,
                last_season_seen=2023,
                features=_outfield_profile(playmaking=2.2, defending=0.2, attacking=0.0, discipline=1.0),
            ),
            _make_row(
                record_id="kroos_2022",
                player_id="752",
                player_name="T. Kroos",
                team_name="Real Madrid",
                position="Midfielder",
                season=2022,
                last_season_seen=2023,
                features=_outfield_profile(playmaking=2.15, defending=0.2, attacking=0.0, discipline=1.0),
            ),
            # Candidate A (retired in 2024): 3 seasons, 2022 is closest to Kroos 2023
            _make_row(
                record_id="candA_2021",
                player_id="9001",
                player_name="Retired Mid",
                team_name="Club X",
                position="Midfielder",
                season=2021,
                last_season_seen=2024,
                features=_outfield_profile(playmaking=1.2, defending=0.5, attacking=0.2, discipline=0.5),
            ),
            _make_row(
                record_id="candA_2022",
                player_id="9001",
                player_name="Retired Mid",
                team_name="Club X",
                position="Midfielder",
                season=2022,
                last_season_seen=2024,
                features=_outfield_profile(playmaking=2.18, defending=0.22, attacking=0.02, discipline=0.98),
            ),
            _make_row(
                record_id="candA_2024",
                player_id="9001",
                player_name="Retired Mid",
                team_name="Club X",
                position="Midfielder",
                season=2024,
                last_season_seen=2024,
                features=_outfield_profile(playmaking=0.8, defending=0.8, attacking=-0.3, discipline=0.2),
            ),
            # Candidate B (last_season_seen=2026, but only qualified in prior seasons 2022 & 2025):
            # MUST be excluded from current scope (strict season_identity == active_season rule)
            _make_row(
                record_id="candB_2022",
                player_id="9002",
                player_name="Prior Season Active Mid",
                team_name="Club Y",
                position="Midfielder",
                season=2022,
                last_season_seen=2026,
                minutes=2500,
                features=_outfield_profile(playmaking=1.9, defending=0.3, attacking=0.1, discipline=0.8),
            ),
            _make_row(
                record_id="candB_2025",
                player_id="9002",
                player_name="Prior Season Active Mid",
                team_name="Club Y",
                position="Midfielder",
                season=2025,
                last_season_seen=2026,
                minutes=2600,
                features=_outfield_profile(playmaking=2.0, defending=0.25, attacking=0.05, discipline=0.9),
            ),
            # Candidate D (mid-season transfer in 2026 with 2 qualified stints; highest minutes wins)
            _make_row(
                record_id="candD_2026_lowmin",
                player_id="9006",
                player_name="Transfer Mid",
                team_name="Club Y1",
                position="Midfielder",
                season=2026,
                last_season_seen=2026,
                is_current_season=True,
                minutes=900,
                features=_outfield_profile(playmaking=0.5, defending=0.5, attacking=0.5, discipline=0.5),
            ),
            _make_row(
                record_id="candD_2026_highmin",
                player_id="9006",
                player_name="Transfer Mid",
                team_name="Club Y2",
                position="Midfielder",
                season=2026,
                last_season_seen=2026,
                is_current_season=True,
                minutes=2800,
                features=_outfield_profile(playmaking=1.7, defending=0.3, attacking=0.1, discipline=0.7),
            ),
            # Active 2026 anchor row (is_current_season_identity=True)
            _make_row(
                record_id="candC_2026",
                player_id="9003",
                player_name="Active Defender",
                team_name="Club Z",
                position="Defender",
                season=2026,
                last_season_seen=2026,
                is_current_season=True,
                minutes=1800,
                features=_outfield_profile(playmaking=-1.0, defending=2.0, attacking=-0.8, discipline=-0.3),
            ),
            # Unqualified row (must be ignored)
            _make_row(
                record_id="unqual_2026",
                player_id="9004",
                player_name="Unqualified Clone",
                team_name="Club Z",
                position="Midfielder",
                season=2026,
                last_season_seen=2026,
                is_current_season=True,
                minutes=120,
                is_qualified=False,
                features=_outfield_profile(playmaking=2.2, defending=0.2, attacking=0.0, discipline=1.0),
            ),
            # Low coverage row (missing >50% of outfield features -> skipped)
            _make_row(
                record_id="lowcov_2026",
                player_id="9005",
                player_name="Sparse Player",
                team_name="Club Z",
                position="Midfielder",
                season=2026,
                last_season_seen=2026,
                is_current_season=True,
                minutes=1500,
                features={"goals_p90_offensive": 0.2, "passes_total_p90_offensive": 60.0},
            ),
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            gold_path = tmp / "gold.csv"
            out_path = tmp / "sim.csv"
            _write_csv(gold_path, rows)

            summary = build_similarity_top10(
                gold_file=gold_path,
                out_file=out_path,
                top_k=5,
                force_stdlib=True,
            )

            self.assertEqual(summary.active_season, 2026)
            self.assertEqual(summary.skipped_low_coverage, 1)
            self.assertEqual(summary.outfield_current_candidates, 2)  # candD (2026_highmin) + candC (2026)

            out_rows = _read_similarity_rows(out_path)

            # Check Kroos 2023 historical scope
            kroos_hist = [
                r for r in out_rows
                if r["target_record_id"] == "kroos_2023" and r["scope"] == "historical"
            ]
            hist_player_ids = [r["similar_player_id"] for r in kroos_hist]
            # Self-exclusion: 752 (kroos_2022) must never appear
            self.assertNotIn("752", hist_player_ids)
            # Unqualified and low-coverage players must never appear
            self.assertNotIn("9004", hist_player_ids)
            self.assertNotIn("9005", hist_player_ids)
            # Strict deduplication: each player_id appears at most once
            self.assertEqual(len(hist_player_ids), len(set(hist_player_ids)))
            # Candidate A appears once at its closest season (2022), at rank 1
            self.assertEqual(kroos_hist[0]["similar_player_id"], "9001")
            self.assertEqual(kroos_hist[0]["similar_record_id"], "candA_2022")
            # Candidate B (prior seasons only) is still eligible in historical scope
            self.assertIn("9002", hist_player_ids)

            # Check Kroos 2023 current scope
            kroos_curr = [
                r for r in out_rows
                if r["target_record_id"] == "kroos_2023" and r["scope"] == "current"
            ]
            curr_player_ids = [r["similar_player_id"] for r in kroos_curr]
            # Retired candidate A (last_season_seen=2024) must NOT appear in current scope
            self.assertNotIn("9001", curr_player_ids)
            self.assertNotIn("752", curr_player_ids)
            # Prior-season-only candidate B (last_season_seen=2026, no qualified 2026 row) must NOT appear
            self.assertNotIn("9002", curr_player_ids)
            # Only strictly qualified 2026 players (9006 and 9003) appear; 9006 uses highest-minutes stint
            self.assertEqual(curr_player_ids, ["9006", "9003"])
            self.assertEqual(kroos_curr[0]["similar_record_id"], "candD_2026_highmin")

    def test_numpy_and_stdlib_backends_match_when_numpy_available(self) -> None:
        from scripts import build_similarity_top10 as mod

        if mod.np is None:
            self.skipTest("numpy not installed; skipping backend parity check")

        rows = [
            _make_row(
                record_id=f"p{i}_2025",
                player_id=str(i),
                player_name=f"Player {i}",
                team_name="Club A",
                position="Midfielder" if i % 2 == 0 else "Defender",
                season=2025,
                last_season_seen=2025,
                is_current_season=True,
                league_avg_elo=1600.0 + i * 10.0,
                features=_outfield_profile(
                    attacking=(i % 3) * 0.7,
                    playmaking=((i + 1) % 4) * 0.6,
                    defending=((i + 2) % 3) * 0.8,
                    discipline=(i % 2) * 0.5,
                ),
            )
            for i in range(1, 9)
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            gold_path = tmp / "gold.csv"
            out_stdlib = tmp / "sim_stdlib.csv"
            out_numpy = tmp / "sim_numpy.csv"
            _write_csv(gold_path, rows)

            s1 = build_similarity_top10(gold_path, out_stdlib, top_k=3, force_stdlib=True)
            s2 = build_similarity_top10(gold_path, out_numpy, top_k=3, force_stdlib=False)
            self.assertEqual(s1.backend, "stdlib")
            self.assertEqual(s2.backend, "numpy")
            key_cols = (
                "target_record_id",
                "pool",
                "scope",
                "rank",
                "similar_record_id",
                "similar_player_id",
                "similarity_pct",
                "league_elo_gap",
            )
            r1 = [{k: row[k] for k in key_cols} for row in _read_similarity_rows(out_stdlib)]
            r2 = [{k: row[k] for k in key_cols} for row in _read_similarity_rows(out_numpy)]
            self.assertEqual(r1, r2)


if __name__ == "__main__":
    unittest.main()
