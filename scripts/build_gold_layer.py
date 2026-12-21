#!/usr/bin/env python3
"""Zero-dependency offline Silver -> Gold analytics pipeline for API-Football v3 data lake.

Reads a Silver player-season-club CSV (plain .csv or .csv.gz) and produces the
218-column Gold analytical table with:
  - All 102 Silver columns preserved verbatim
  - 3 cohort control columns (qualification flag + league/global cohort sizes)
  - 5 inverted negative-polarity columns (_inv_)
  - 108 dual standardization columns (27 metrics x {z_league, pctl_league, z_global, pctl_global})
"""

from __future__ import annotations

import argparse
import csv
import gzip
import math
import os
import shutil
import sys
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO


DEFAULT_SILVER_FILE = Path("data_lake") / "silver" / "player_season_club.csv"
DEFAULT_OUT_FILE = Path("data_lake") / "gold" / "player_season_club_gold.csv"
DEFAULT_MIN_MINUTES = 600
DEFAULT_MIN_COHORT = 15

COHORT_CONTROL_COLUMNS: tuple[str, ...] = (
    "is_qualified_sample_gold",
    "league_cohort_size_gold",
    "global_cohort_size_gold",
)

INVERTED_METRICS: tuple[tuple[str, str], ...] = (
    ("penalties_missed_inv_offensive", "penalties_missed_offensive"),
    ("dribbled_past_p90_inv_defensive", "dribbled_past_p90_defensive"),
    ("fouls_committed_p90_inv_defensive", "fouls_committed_p90_defensive"),
    ("yellow_cards_p90_inv_defensive", "yellow_cards_p90_defensive"),
    ("goals_conceded_p90_inv_defensive", "goals_conceded_p90_defensive"),
)

INVERTED_SOURCE_MAP: dict[str, str] = dict(INVERTED_METRICS)

GOLD_STANDARDIZED_METRICS: list[str] = [
    "rating_weighted_participation",
    "lineup_rate_pct_participation",
    "goals_p90_offensive",
    "assists_p90_offensive",
    "ga_p90_offensive",
    "shots_total_p90_offensive",
    "shots_on_p90_offensive",
    "shot_accuracy_pct_offensive",
    "passes_total_p90_offensive",
    "passes_key_p90_offensive",
    "dribbles_success_p90_offensive",
    "dribble_success_pct_offensive",
    "fouls_drawn_p90_offensive",
    "tackles_total_p90_defensive",
    "blocks_p90_defensive",
    "interceptions_p90_defensive",
    "defensive_actions_p90_defensive",
    "duels_won_p90_defensive",
    "duels_won_pct_defensive",
    "saves_p90_defensive",
    "dribbled_past_p90_inv_defensive",
    "fouls_committed_p90_inv_defensive",
    "yellow_cards_p90_inv_defensive",
    "goals_conceded_p90_inv_defensive",
    "minutes_share_pct_club_share",
    "ga_share_pct_club_share",
    "availability_rate_pct_availability",
]

OPTIONAL_ADVANCED_STANDARDIZED_METRICS: list[str] = [
    "xg_p90_advanced",
    "xa_p90_advanced",
    "xg_xa_p90_advanced",
    "big_chances_created_p90_advanced",
    "accurate_long_balls_p90_advanced",
    "accurate_crosses_p90_advanced",
    "aerial_duels_won_p90_advanced",
    "aerial_duels_won_pct_advanced",
    "ground_duels_won_p90_advanced",
    "ground_duels_won_pct_advanced",
    "touches_p90_advanced",
]


@dataclass(frozen=True)
class CohortStats:
    """Precomputed distribution statistics for a single (cohort, metric) slice."""

    mean: float
    pstdev: float
    sorted_values: list[float]


@dataclass
class GoldBuildSummary:
    """Quality and coverage report returned by build_gold_layer."""

    total_rows: int
    qualified_rows: int
    total_columns: int
    min_minutes: int
    min_cohort: int
    league_z_coverage_pct: float
    global_z_coverage_pct: float
    out_file: Path
    out_file_bytes: int
    gzip_file: Path | None = None
    gzip_file_bytes: int | None = None


def parse_float(value: Any) -> float | None:
    """Parse a numeric string/value into float, returning None for empty or non-finite values."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        fval = float(value)
        return fval if math.isfinite(fval) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        fval = float(text)
    except ValueError:
        return None
    return fval if math.isfinite(fval) else None


def invert_metric(value: float | None) -> float | None:
    """Negate a negative-polarity metric while preserving None and avoiding -0.0."""
    if value is None:
        return None
    if value == 0.0:
        return 0.0
    return -value


def compute_cohort_stats(values: list[float]) -> CohortStats:
    """Compute population mean, population standard deviation, and sorted values."""
    n = len(values)
    if n == 0:
        raise ValueError("Cannot compute cohort stats for an empty sequence.")
    sorted_vals = sorted(values)
    mean = math.fsum(sorted_vals) / n
    variance = math.fsum((x - mean) ** 2 for x in sorted_vals) / n
    pstdev = math.sqrt(variance)
    return CohortStats(mean=mean, pstdev=pstdev, sorted_values=sorted_vals)


def compute_z_score(value: float, stats: CohortStats) -> float:
    """Compute population Z-score rounded to 4 decimals (0.0 when pstdev == 0)."""
    if stats.pstdev == 0.0:
        return 0.0
    z = round((value - stats.mean) / stats.pstdev, 4)
    return 0.0 if z == 0.0 else z


def compute_midpoint_percentile(value: float, stats: CohortStats) -> float:
    """Compute midpoint empirical percentile (0.0-100.0) rounded to 1 decimal."""
    sorted_vals = stats.sorted_values
    n = len(sorted_vals)
    lo = bisect_left(sorted_vals, value)
    hi = bisect_right(sorted_vals, value)
    pct = round(((lo + 0.5 * (hi - lo)) / n) * 100.0, 1)
    return 0.0 if pct == 0.0 else pct


def _open_csv_read(path: Path) -> TextIO:
    """Open plain .csv or gzipped .csv.gz for UTF-8 CSV reading."""
    if path.suffix.lower() == ".gz":
        return gzip.open(path, mode="rt", encoding="utf-8", newline="")
    return path.open(mode="r", encoding="utf-8", newline="")


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def _gzip_file_atomic(src_path: Path, dst_gz_path: Path, compresslevel: int = 6) -> int:
    """Compress src_path to dst_gz_path atomically and return compressed size in bytes."""
    dst_gz_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_gz = dst_gz_path.with_name(f".{dst_gz_path.name}.tmp.{os.getpid()}")
    try:
        with src_path.open("rb") as f_in, gzip.open(
            tmp_gz, mode="wb", compresslevel=compresslevel
        ) as f_out:
            shutil.copyfileobj(f_in, f_out, length=1024 * 1024)
        os.replace(tmp_gz, dst_gz_path)
    except Exception:
        try:
            tmp_gz.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return dst_gz_path.stat().st_size


def resolve_standardized_metrics(silver_header: list[str]) -> list[str]:
    """Return core standardized metrics plus any optional advanced metrics present in Silver."""
    header_set = set(silver_header)
    metrics = list(GOLD_STANDARDIZED_METRICS)
    for m in OPTIONAL_ADVANCED_STANDARDIZED_METRICS:
        if m in header_set:
            metrics.append(m)
    return metrics


def build_gold_columns(silver_header: list[str]) -> list[str]:
    """Build the ordered list of Gold output columns from the Silver header."""
    inv_cols = [inv_col for inv_col, _ in INVERTED_METRICS]
    z_pct_cols: list[str] = []
    for metric in resolve_standardized_metrics(silver_header):
        z_pct_cols.extend(
            (
                f"{metric}_z_league",
                f"{metric}_pctl_league",
                f"{metric}_z_global",
                f"{metric}_pctl_global",
            )
        )
    return list(silver_header) + list(COHORT_CONTROL_COLUMNS) + inv_cols + z_pct_cols


def build_gold_layer(
    silver_file: Path = DEFAULT_SILVER_FILE,
    out_file: Path = DEFAULT_OUT_FILE,
    min_minutes: int = DEFAULT_MIN_MINUTES,
    min_cohort: int = DEFAULT_MIN_COHORT,
    write_gzip: bool = False,
) -> GoldBuildSummary:
    """Run two-pass streaming Silver -> Gold transformation and write CSV (and optional .gz)."""
    if not silver_file.is_file():
        raise FileNotFoundError(f"Silver file not found: {silver_file}")
    if min_minutes < 0:
        raise ValueError(f"min_minutes must be >= 0, got {min_minutes}")
    if min_cohort < 1:
        raise ValueError(f"min_cohort must be >= 1, got {min_cohort}")

    # Pass 1: Read header, validate schema, and collect qualified cohort distributions.
    with _open_csv_read(silver_file) as f_in:
        reader = csv.reader(f_in)
        try:
            silver_header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"Silver CSV is empty: {silver_file}") from exc

        col_idx = {name: idx for idx, name in enumerate(silver_header)}
        required_cols = {
            "season_identity",
            "primary_league_id_identity",
            "position_identity",
            "minutes_participation",
        }
        for _, src_col in INVERTED_METRICS:
            required_cols.add(src_col)
        for metric in GOLD_STANDARDIZED_METRICS:
            required_cols.add(INVERTED_SOURCE_MAP.get(metric, metric))

        missing_cols = sorted(c for c in required_cols if c not in col_idx)
        if missing_cols:
            raise ValueError(f"Silver CSV missing required columns: {', '.join(missing_cols)}")

        idx_season = col_idx["season_identity"]
        idx_league_id = col_idx["primary_league_id_identity"]
        idx_position = col_idx["position_identity"]
        idx_minutes = col_idx["minutes_participation"]

        standardized_metrics = resolve_standardized_metrics(silver_header)
        inv_src_indices = [col_idx[src_col] for _, src_col in INVERTED_METRICS]
        metric_specs: list[tuple[int, bool]] = [
            (
                col_idx[INVERTED_SOURCE_MAP[m]] if m in INVERTED_SOURCE_MAP else col_idx[m],
                m in INVERTED_SOURCE_MAP,
            )
            for m in standardized_metrics
        ]
        num_metrics = len(metric_specs)

        league_cohort_counts: dict[tuple[str, str, str], int] = defaultdict(int)
        global_cohort_counts: dict[tuple[str, str], int] = defaultdict(int)
        league_metric_values: dict[tuple[str, str, str], list[list[float]]] = {}
        global_metric_values: dict[tuple[str, str], list[list[float]]] = {}

        for row in reader:
            minutes = parse_float(row[idx_minutes])
            if minutes is None or minutes < min_minutes:
                continue

            season = row[idx_season].strip()
            league_id = row[idx_league_id].strip()
            position = row[idx_position].strip()

            has_global_key = bool(season and position)
            has_league_key = bool(has_global_key and league_id)

            g_key = (season, position)
            l_key = (season, league_id, position)

            if has_global_key:
                global_cohort_counts[g_key] += 1
                g_lists = global_metric_values.get(g_key)
                if g_lists is None:
                    g_lists = [[] for _ in range(num_metrics)]
                    global_metric_values[g_key] = g_lists
            else:
                g_lists = None

            if has_league_key:
                league_cohort_counts[l_key] += 1
                l_lists = league_metric_values.get(l_key)
                if l_lists is None:
                    l_lists = [[] for _ in range(num_metrics)]
                    league_metric_values[l_key] = l_lists
            else:
                l_lists = None

            if g_lists is None and l_lists is None:
                continue

            for m_idx, (src_idx, is_inv) in enumerate(metric_specs):
                val = parse_float(row[src_idx])
                if val is None:
                    continue
                if is_inv:
                    val = invert_metric(val)
                    assert val is not None
                if l_lists is not None:
                    l_lists[m_idx].append(val)
                if g_lists is not None:
                    g_lists[m_idx].append(val)

    # Precompute cohort stats only when non-null sample count >= min_cohort.
    league_stats: dict[tuple[str, str, str], list[CohortStats | None]] = {}
    for l_key, lists in league_metric_values.items():
        league_stats[l_key] = [
            compute_cohort_stats(vals) if len(vals) >= min_cohort else None
            for vals in lists
        ]
    league_metric_values.clear()

    global_stats: dict[tuple[str, str], list[CohortStats | None]] = {}
    for g_key, lists in global_metric_values.items():
        global_stats[g_key] = [
            compute_cohort_stats(vals) if len(vals) >= min_cohort else None
            for vals in lists
        ]
    global_metric_values.clear()

    # Pass 2: Stream Silver rows, append Gold columns, and write atomically.
    gold_header = build_gold_columns(silver_header)
    empty_z_pct: list[Any] = [None] * (num_metrics * 4)

    out_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = out_file.with_name(f".{out_file.name}.tmp.{os.getpid()}")

    total_rows = 0
    qualified_rows = 0
    qualified_non_null_cells = 0
    league_z_populated_cells = 0
    global_z_populated_cells = 0

    try:
        with _open_csv_read(silver_file) as f_in, tmp_out.open(
            mode="w", encoding="utf-8", newline=""
        ) as f_out:
            reader = csv.reader(f_in)
            next(reader)  # skip Silver header
            writer = csv.writer(f_out)
            writer.writerow(gold_header)

            for row in reader:
                total_rows += 1
                minutes = parse_float(row[idx_minutes])
                is_qualified = minutes is not None and minutes >= min_minutes

                season = row[idx_season].strip()
                league_id = row[idx_league_id].strip()
                position = row[idx_position].strip()

                g_key = (season, position)
                l_key = (season, league_id, position)

                league_size = (
                    league_cohort_counts.get(l_key, 0)
                    if (season and league_id and position)
                    else 0
                )
                global_size = (
                    global_cohort_counts.get(g_key, 0)
                    if (season and position)
                    else 0
                )

                inv_values = [invert_metric(parse_float(row[src_idx])) for src_idx in inv_src_indices]

                if not is_qualified:
                    out_row: list[Any] = [
                        *row,
                        False,
                        league_size,
                        global_size,
                        *inv_values,
                        *empty_z_pct,
                    ]
                    writer.writerow(out_row)
                    continue

                qualified_rows += 1
                l_cohort_stats = league_stats.get(l_key) if (season and league_id and position) else None
                g_cohort_stats = global_stats.get(g_key) if (season and position) else None

                z_pct_values: list[Any] = []
                for m_idx, (src_idx, is_inv) in enumerate(metric_specs):
                    val = parse_float(row[src_idx])
                    if val is None:
                        z_pct_values.extend((None, None, None, None))
                        continue
                    if is_inv:
                        val = invert_metric(val)
                        assert val is not None

                    qualified_non_null_cells += 1

                    l_stat = l_cohort_stats[m_idx] if l_cohort_stats is not None else None
                    if l_stat is not None:
                        z_l: float | None = compute_z_score(val, l_stat)
                        pct_l: float | None = compute_midpoint_percentile(val, l_stat)
                        league_z_populated_cells += 1
                    else:
                        z_l = None
                        pct_l = None

                    g_stat = g_cohort_stats[m_idx] if g_cohort_stats is not None else None
                    if g_stat is not None:
                        z_g: float | None = compute_z_score(val, g_stat)
                        pct_g: float | None = compute_midpoint_percentile(val, g_stat)
                        global_z_populated_cells += 1
                    else:
                        z_g = None
                        pct_g = None

                    z_pct_values.extend((z_l, pct_l, z_g, pct_g))

                writer.writerow(
                    [
                        *row,
                        True,
                        league_size,
                        global_size,
                        *inv_values,
                        *z_pct_values,
                    ]
                )

        os.replace(tmp_out, out_file)
    except Exception:
        try:
            tmp_out.unlink(missing_ok=True)
        except OSError:
            pass
        raise

    out_bytes = out_file.stat().st_size
    gzip_path: Path | None = None
    gzip_bytes: int | None = None
    if write_gzip:
        gzip_path = out_file.with_name(f"{out_file.name}.gz")
        gzip_bytes = _gzip_file_atomic(out_file, gzip_path)

    league_cov = (
        round((league_z_populated_cells / qualified_non_null_cells) * 100.0, 2)
        if qualified_non_null_cells > 0
        else 0.0
    )
    global_cov = (
        round((global_z_populated_cells / qualified_non_null_cells) * 100.0, 2)
        if qualified_non_null_cells > 0
        else 0.0
    )

    return GoldBuildSummary(
        total_rows=total_rows,
        qualified_rows=qualified_rows,
        total_columns=len(gold_header),
        min_minutes=min_minutes,
        min_cohort=min_cohort,
        league_z_coverage_pct=league_cov,
        global_z_coverage_pct=global_cov,
        out_file=out_file,
        out_file_bytes=out_bytes,
        gzip_file=gzip_path,
        gzip_file_bytes=gzip_bytes,
    )


def print_summary_report(summary: GoldBuildSummary) -> None:
    """Print a concise Gold layer summary report to stdout."""
    qual_pct = (
        (summary.qualified_rows / summary.total_rows) * 100.0
        if summary.total_rows > 0
        else 0.0
    )
    lines = [
        f"Gold layer built: {summary.out_file} ({_format_bytes(summary.out_file_bytes)})",
        f"  - Total rows: {summary.total_rows:,} | Qualified (>={summary.min_minutes} min): "
        f"{summary.qualified_rows:,} ({qual_pct:.2f}%)",
        f"  - Total columns: {summary.total_columns}",
        f"  - League Z-score coverage (cohort >={summary.min_cohort}): {summary.league_z_coverage_pct:.2f}%",
        f"  - Global Z-score coverage (cohort >={summary.min_cohort}): {summary.global_z_coverage_pct:.2f}%",
    ]
    if summary.gzip_file is not None and summary.gzip_file_bytes is not None:
        lines.append(
            f"  - Gzip output: {summary.gzip_file} ({_format_bytes(summary.gzip_file_bytes)})"
        )
    print("\n".join(lines), flush=True)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Offline Silver -> Gold analytical pipeline producing "
            "player_season_club_gold.csv (218 columns)."
        ),
    )
    parser.add_argument(
        "--silver-file",
        type=Path,
        default=DEFAULT_SILVER_FILE,
        help="Input Silver CSV or .csv.gz path (default: data_lake/silver/player_season_club.csv).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help="Output Gold CSV path (default: data_lake/gold/player_season_club_gold.csv).",
    )
    parser.add_argument(
        "--min-minutes",
        type=int,
        default=DEFAULT_MIN_MINUTES,
        help="Minimum minutes_participation to qualify for standardization (default: 600).",
    )
    parser.add_argument(
        "--min-cohort",
        type=int,
        default=DEFAULT_MIN_COHORT,
        help="Minimum non-null qualified players in a cohort to compute Z/pct (default: 15).",
    )
    parser.add_argument(
        "--gzip",
        action="store_true",
        help="Also write compressed <out-file>.gz atomically.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    summary = build_gold_layer(
        silver_file=args.silver_file,
        out_file=args.out_file,
        min_minutes=args.min_minutes,
        min_cohort=args.min_cohort,
        write_gzip=args.gzip,
    )
    print_summary_report(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
