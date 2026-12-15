#!/usr/bin/env python3
"""Offline Gold player similarity pipeline (Top-K per target across historical and current scopes).

Reads a Gold player-season-club CSV (plain .csv or .csv.gz) and produces a normalized
13-column similarity table with:
  - Two isolated pools:
      * outfield: all qualified rows where position_identity != "Goalkeeper" (18 features)
      * goalkeeper: all qualified rows where position_identity == "Goalkeeper" (6 features)
  - Pool-level Z-score standardization clipped to [-4.0, 4.0], null imputation to 0.0,
    and L2 row normalization for cosine similarity.
  - Two scopes per target row with strict deduplication by similar_player_id:
      * current: strictly 1 qualified row per player in season_identity == active_season
        (highest minutes_participation tie-breaker for mid-season transfers)
      * historical: strictly closed past seasons (season_identity < active_season),
        excluding target.player_id AND excluding similar_player_ids present in the
        target's top --exclude-current-top-n (default 5) current matches, keeping at
        most 1 season per similar_player_id
  - Explainability columns: top_3_closest_metrics, top_2_diff_metrics, league_elo_gap.

Works with zero required third-party dependencies (pure Python stdlib fallback) and
automatically accelerates batched float32 cosine similarity with NumPy when installed.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import math
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

try:
    import numpy as np
except ImportError:  # pragma: no cover
    np = None  # type: ignore[assignment]


DEFAULT_GOLD_FILE = Path("data_lake") / "gold" / "player_season_club_gold.csv"
DEFAULT_OUT_FILE = Path("data_lake") / "gold" / "player_similarity_top10.csv"
DEFAULT_TOP_K = 10
DEFAULT_EXCLUDE_CURRENT_TOP_N = 5
DEFAULT_MIN_FEATURE_COVERAGE = 0.5
Z_CLIP_LIMIT = 4.0
DEFAULT_BATCH_SIZE = 512

OUTFIELD_FEATURES: tuple[str, ...] = (
    "goals_p90_offensive",
    "assists_p90_offensive",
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
    "duels_won_p90_defensive",
    "duels_won_pct_defensive",
    "dribbled_past_p90_inv_defensive",
    "fouls_committed_p90_inv_defensive",
    "yellow_cards_p90_inv_defensive",
)

GOALKEEPER_FEATURES: tuple[str, ...] = (
    "saves_p90_defensive",
    "goals_conceded_p90_inv_defensive",
    "passes_total_p90_offensive",
    "rating_weighted_participation",
    "clean_sheet_pct_club_context",
    "availability_rate_pct_availability",
)

DOMAIN_SUFFIXES: tuple[str, ...] = (
    "_offensive",
    "_defensive",
    "_participation",
    "_club_context",
    "_availability",
    "_club_share",
    "_elo",
)

OUTPUT_COLUMNS: tuple[str, ...] = (
    "target_record_id",
    "target_label",
    "pool",
    "scope",
    "rank",
    "similar_record_id",
    "similar_player_id",
    "similar_label",
    "similar_position",
    "similarity_pct",
    "league_elo_gap",
    "top_3_closest_metrics",
    "top_2_diff_metrics",
)


@dataclass(frozen=True)
class PoolRecord:
    """Compact representation of a qualified Gold row eligible for similarity."""

    record_id: str
    label: str
    player_id: str
    position: str
    season: int
    last_season_seen: int | None
    minutes: float
    league_avg_elo: float | None
    raw_features: tuple[float | None, ...]


@dataclass
class SimilarityBuildSummary:
    """Execution metrics and file sizes returned by build_similarity_top10."""

    backend: str
    active_season: int | None
    top_k: int
    exclude_current_top_n: int
    min_feature_coverage: float
    outfield_targets: int
    outfield_historical_candidates: int
    outfield_current_candidates: int
    goalkeeper_targets: int
    goalkeeper_historical_candidates: int
    goalkeeper_current_candidates: int
    skipped_low_coverage: int
    total_output_rows: int
    elapsed_seconds: float
    out_file: Path
    out_file_bytes: int
    gzip_file: Path | None = None
    gzip_file_bytes: int | None = None


def strip_domain_suffix(feature_name: str) -> str:
    """Strip domain suffix from a Gold feature name for compact explainability output."""
    for suffix in DOMAIN_SUFFIXES:
        if feature_name.endswith(suffix):
            return feature_name[: -len(suffix)]
    return feature_name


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


def parse_int(value: Any) -> int | None:
    """Parse an integer string/value, returning None for empty or invalid values."""
    fval = parse_float(value)
    if fval is None:
        return None
    return int(round(fval))


def parse_bool(value: Any) -> bool:
    """Parse a boolean CSV field."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"true", "1", "yes"}


def _open_csv_text(path: Path) -> TextIO:
    """Open plain .csv or compressed .csv.gz as UTF-8 text."""
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def _gzip_file_atomic(src_path: Path, gz_path: Path) -> int:
    """Compress src_path into gz_path atomically and return compressed size in bytes."""
    tmp_gz = gz_path.with_name(f"{gz_path.name}.tmp")
    try:
        with src_path.open("rb") as f_in, gzip.open(tmp_gz, "wb", compresslevel=6) as f_out:
            shutil.copyfileobj(f_in, f_out, length=1024 * 1024)
        os.replace(tmp_gz, gz_path)
    except Exception:
        try:
            tmp_gz.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return gz_path.stat().st_size


def _format_bytes(num_bytes: int) -> str:
    """Format byte size in human-readable units."""
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024.0 or unit == "GB":
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{num_bytes} B"


def _build_record_label(row: list[str], idx_map: dict[str, int]) -> str:
    """Return record_label_identity or synthesize '<player> | <team> | <season>'."""
    label_idx = idx_map.get("record_label_identity")
    if label_idx is not None:
        label = row[label_idx].strip()
        if label:
            return label
    player = row[idx_map["player_name_identity"]].strip() if "player_name_identity" in idx_map else ""
    team = row[idx_map["team_name_identity"]].strip() if "team_name_identity" in idx_map else ""
    season = row[idx_map["season_identity"]].strip() if "season_identity" in idx_map else ""
    return f"{player} | {team} | {season}"


def load_gold_pools(
    gold_file: Path,
    *,
    active_season: int | None = None,
    min_feature_coverage: float = DEFAULT_MIN_FEATURE_COVERAGE,
) -> tuple[list[PoolRecord], list[PoolRecord], int | None, int]:
    """Load qualified Gold rows into outfield and goalkeeper pools.

    Returns (outfield_records, goalkeeper_records, resolved_active_season, skipped_low_coverage).
    """
    outfield_records: list[PoolRecord] = []
    goalkeeper_records: list[PoolRecord] = []
    skipped_low_coverage = 0

    max_current_season: int | None = None
    max_any_season: int | None = None

    with _open_csv_text(gold_file) as f_in:
        reader = csv.reader(f_in)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"Empty Gold CSV: {gold_file}") from exc

        idx_map = {col: i for i, col in enumerate(header)}

        required_cols = {
            "record_id_identity",
            "player_id_identity",
            "position_identity",
            "season_identity",
            "is_qualified_sample_gold",
            *OUTFIELD_FEATURES,
            *GOALKEEPER_FEATURES,
        }
        missing = sorted(c for c in required_cols if c not in idx_map)
        if missing:
            raise ValueError(f"Gold CSV missing required columns: {missing}")

        idx_record_id = idx_map["record_id_identity"]
        idx_player_id = idx_map["player_id_identity"]
        idx_position = idx_map["position_identity"]
        idx_season = idx_map["season_identity"]
        idx_is_curr = idx_map.get("is_current_season_identity")
        idx_last_seen = idx_map.get("last_season_seen_identity")
        idx_minutes = idx_map.get("minutes_participation")
        idx_elo = idx_map.get("league_avg_elo_elo")
        idx_qualified = idx_map["is_qualified_sample_gold"]

        outfield_feat_indices = tuple(idx_map[c] for c in OUTFIELD_FEATURES)
        gk_feat_indices = tuple(idx_map[c] for c in GOALKEEPER_FEATURES)
        n_outfield_feats = len(outfield_feat_indices)
        n_gk_feats = len(gk_feat_indices)

        for row in reader:
            if not row:
                continue

            season_val = parse_int(row[idx_season])
            if season_val is not None:
                if max_any_season is None or season_val > max_any_season:
                    max_any_season = season_val
                if idx_is_curr is not None and parse_bool(row[idx_is_curr]):
                    if max_current_season is None or season_val > max_current_season:
                        max_current_season = season_val

            if not parse_bool(row[idx_qualified]):
                continue

            position = row[idx_position].strip()
            is_gk = position == "Goalkeeper"
            feat_indices = gk_feat_indices if is_gk else outfield_feat_indices
            n_feats = n_gk_feats if is_gk else n_outfield_feats

            raw_feats = tuple(parse_float(row[i]) for i in feat_indices)
            valid_count = sum(1 for v in raw_feats if v is not None)
            if (valid_count / n_feats) < min_feature_coverage:
                skipped_low_coverage += 1
                continue

            last_seen = parse_int(row[idx_last_seen]) if idx_last_seen is not None else season_val
            minutes_val = parse_float(row[idx_minutes]) if idx_minutes is not None else None
            elo_val = parse_float(row[idx_elo]) if idx_elo is not None else None

            rec = PoolRecord(
                record_id=row[idx_record_id].strip(),
                label=_build_record_label(row, idx_map),
                player_id=row[idx_player_id].strip(),
                position=position,
                season=season_val if season_val is not None else 0,
                last_season_seen=last_seen,
                minutes=minutes_val if minutes_val is not None else 0.0,
                league_avg_elo=elo_val,
                raw_features=raw_feats,
            )
            if is_gk:
                goalkeeper_records.append(rec)
            else:
                outfield_records.append(rec)

    resolved_active_season = (
        active_season
        if active_season is not None
        else (max_current_season if max_current_season is not None else max_any_season)
    )
    return outfield_records, goalkeeper_records, resolved_active_season, skipped_low_coverage


def select_historical_candidate_indices(
    records: list[PoolRecord],
    active_season: int | None,
) -> list[int]:
    """Return all qualified row indices strictly from closed past seasons (< active_season)."""
    if active_season is None:
        return []
    return [idx for idx, rec in enumerate(records) if rec.season < active_season]


def select_current_candidate_indices(
    records: list[PoolRecord],
    active_season: int | None,
) -> list[int]:
    """Pick at most 1 qualified row index per player strictly in active_season.

    Strict active rule: season == active_season (no fallback to prior seasons even if
    last_season_seen == active_season).
    Tie-breaker (e.g. mid-season transfer): highest minutes, then lexicographically
    highest record_id.
    """
    if active_season is None:
        return []

    best_by_player: dict[str, tuple[tuple[float, str], int]] = {}
    for idx, rec in enumerate(records):
        if rec.season != active_season:
            continue
        key = (rec.minutes, rec.record_id)
        prev = best_by_player.get(rec.player_id)
        if prev is None or key > prev[0]:
            best_by_player[rec.player_id] = (key, idx)

    return sorted(entry[1] for entry in best_by_player.values())


def standardize_and_normalize_stdlib(
    records: list[PoolRecord],
    n_features: int,
) -> tuple[list[list[float]], list[list[float]]]:
    """Compute clipped Z-vectors and L2-normalized unit vectors using pure Python stdlib."""
    n_rows = len(records)
    if n_rows == 0:
        return [], []

    means: list[float] = [0.0] * n_features
    pstdevs: list[float] = [0.0] * n_features

    for j in range(n_features):
        vals = [rec.raw_features[j] for rec in records if rec.raw_features[j] is not None]
        if not vals:
            continue
        mean = sum(vals) / len(vals)
        variance = sum((v - mean) ** 2 for v in vals) / len(vals)
        means[j] = mean
        pstdevs[j] = math.sqrt(variance)

    z_matrix: list[list[float]] = []
    u_matrix: list[list[float]] = []
    for rec in records:
        z_row: list[float] = [0.0] * n_features
        norm_sq = 0.0
        for j in range(n_features):
            val = rec.raw_features[j]
            if val is None or pstdevs[j] == 0.0:
                z_val = 0.0
            else:
                z_val = (val - means[j]) / pstdevs[j]
                if z_val > Z_CLIP_LIMIT:
                    z_val = Z_CLIP_LIMIT
                elif z_val < -Z_CLIP_LIMIT:
                    z_val = -Z_CLIP_LIMIT
            z_row[j] = z_val
            norm_sq += z_val * z_val

        norm = math.sqrt(norm_sq)
        if norm > 0.0:
            inv_norm = 1.0 / norm
            u_row = [z_val * inv_norm for z_val in z_row]
        else:
            u_row = [0.0] * n_features

        z_matrix.append(z_row)
        u_matrix.append(u_row)

    return z_matrix, u_matrix


def standardize_and_normalize_numpy(
    records: list[PoolRecord],
    n_features: int,
) -> tuple[Any, Any]:
    """Compute clipped float32 Z-matrix and L2-normalized float32 U-matrix using NumPy."""
    assert np is not None
    n_rows = len(records)
    if n_rows == 0:
        empty = np.empty((0, n_features), dtype=np.float32)
        return empty, empty

    raw = np.full((n_rows, n_features), np.nan, dtype=np.float64)
    for i, rec in enumerate(records):
        for j, val in enumerate(rec.raw_features):
            if val is not None:
                raw[i, j] = val

    z_mat = np.zeros((n_rows, n_features), dtype=np.float64)
    for j in range(n_features):
        col = raw[:, j]
        valid_mask = ~np.isnan(col)
        if not np.any(valid_mask):
            continue
        valid_vals = col[valid_mask]
        mean = float(np.mean(valid_vals))
        pstdev = float(np.std(valid_vals, ddof=0))
        if pstdev > 0.0:
            z_col = (valid_vals - mean) / pstdev
            np.clip(z_col, -Z_CLIP_LIMIT, Z_CLIP_LIMIT, out=z_col)
            z_mat[valid_mask, j] = z_col

    z_f32 = z_mat.astype(np.float32)
    norms = np.linalg.norm(z_f32, axis=1, keepdims=True)
    u_f32 = np.divide(
        z_f32,
        norms,
        out=np.zeros_like(z_f32),
        where=norms > 0.0,
    )
    return z_f32, u_f32


def _explain_pair(
    z_target: Any,
    u_target: Any,
    z_cand: Any,
    u_cand: Any,
    short_names: tuple[str, ...],
) -> tuple[str, str]:
    """Compute gap-penalized top_3_closest_metrics and strictly disjoint top_2_diff_metrics."""
    n_feats = len(short_names)
    pos_contribs: list[tuple[float, int]] = []
    diffs: list[tuple[float, int]] = []

    for j in range(n_feats):
        z_t = float(z_target[j])
        z_c = float(z_cand[j])
        diff = abs(z_t - z_c)
        contrib = float(u_target[j]) * float(u_cand[j])
        if contrib > 0.0:
            score = contrib / (1.0 + diff)
            pos_contribs.append((-score, j))
        diffs.append((-diff, j))

    pos_contribs.sort()
    closest_indices = [j for _, j in pos_contribs[:3]]
    closest_set = set(closest_indices)

    diffs.sort()
    diff_indices = [j for _, j in diffs if j not in closest_set][:2]

    closest = ";".join(short_names[j] for j in closest_indices)
    diff_str = ";".join(short_names[j] for j in diff_indices)
    return closest, diff_str


def _format_elo_gap(target_elo: float | None, cand_elo: float | None) -> str | float:
    """Compute rounded league_elo_gap (similar - target) or empty string if either is null."""
    if target_elo is None or cand_elo is None:
        return ""
    gap = round(cand_elo - target_elo, 1)
    return 0.0 if gap == 0.0 else gap


def _format_similarity_pct(cos_sim: float) -> float:
    """Map cosine similarity to [0.0, 100.0] rounded to 1 decimal."""
    clamped = min(1.0, max(0.0, float(cos_sim)))
    pct = round(clamped * 100.0, 1)
    return 0.0 if pct == 0.0 else pct


def _select_top_k_unique_from_scores_numpy(
    scores: Any,
    excluded_player_ids: set[str] | frozenset[str],
    candidate_player_ids: list[str],
    top_k: int,
    *,
    deduplicate_players: bool,
) -> list[tuple[int, float]]:
    """Select top-K candidate indices with highest score, excluding excluded_player_ids.

    Uses fast O(N) argpartition on a shortlist and falls back to full argsort if
    deduplication or exclusions do not fill top_k from the shortlist.
    """
    assert np is not None
    n_cand = len(candidate_player_ids)
    if n_cand == 0 or top_k <= 0:
        return []

    n_excluded = len(excluded_player_ids)
    shortlist_size = (
        min(n_cand, max((top_k + n_excluded) * 12, 128))
        if deduplicate_players
        else min(n_cand, top_k + n_excluded + 1)
    )

    if shortlist_size < n_cand:
        part_idx = np.argpartition(-scores, shortlist_size - 1)[:shortlist_size]
        part_scores = scores[part_idx]
        order = np.argsort(-part_scores, kind="mergesort")
        ordered_indices = part_idx[order]
    else:
        ordered_indices = np.argsort(-scores, kind="mergesort")

    results: list[tuple[int, float]] = []
    seen_players: set[str] = set(excluded_player_ids)
    for cand_idx_np in ordered_indices:
        cand_idx = int(cand_idx_np)
        pid = candidate_player_ids[cand_idx]
        if pid in seen_players:
            continue
        seen_players.add(pid)
        results.append((cand_idx, float(scores[cand_idx])))
        if len(results) == top_k:
            return results

    # Rare fallback if shortlist had many duplicate seasons/exclusions and didn't fill top_k
    if shortlist_size < n_cand:
        full_order = np.argsort(-scores, kind="mergesort")
        results = []
        seen_players = set(excluded_player_ids)
        for cand_idx_np in full_order:
            cand_idx = int(cand_idx_np)
            pid = candidate_player_ids[cand_idx]
            if pid in seen_players:
                continue
            seen_players.add(pid)
            results.append((cand_idx, float(scores[cand_idx])))
            if len(results) == top_k:
                break

    return results


def _write_pool_similarities_numpy(
    pool_name: str,
    records: list[PoolRecord],
    historical_indices: list[int],
    current_indices: list[int],
    features: tuple[str, ...],
    top_k: int,
    exclude_current_top_n: int,
    writer: Any,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Compute and stream Top-K historical + current similarities for a pool using NumPy."""
    assert np is not None
    n_rows = len(records)
    if n_rows == 0:
        return 0

    short_names = tuple(strip_domain_suffix(f) for f in features)
    z_mat, u_mat = standardize_and_normalize_numpy(records, len(features))

    u_hist = u_mat[historical_indices] if historical_indices else None
    hist_player_ids = [records[i].player_id for i in historical_indices]

    u_curr = u_mat[current_indices] if current_indices else None
    curr_player_ids = [records[i].player_id for i in current_indices]
    curr_select_k = max(top_k, exclude_current_top_n)

    written_rows = 0
    for start in range(0, n_rows, batch_size):
        end = min(start + batch_size, n_rows)
        u_batch = u_mat[start:end]

        hist_scores_batch = (u_batch @ u_hist.T) if u_hist is not None else None
        curr_scores_batch = (u_batch @ u_curr.T) if u_curr is not None else None

        batch_out_rows: list[list[Any]] = []
        for local_i, target_idx in enumerate(range(start, end)):
            target = records[target_idx]
            z_t = z_mat[target_idx]
            u_t = u_mat[target_idx]

            # Compute current scope first so its top-N player_ids can be excluded from historical
            curr_matches_full: list[tuple[int, float]] = []
            if curr_scores_batch is not None:
                curr_matches_full = _select_top_k_unique_from_scores_numpy(
                    curr_scores_batch[local_i],
                    {target.player_id},
                    curr_player_ids,
                    curr_select_k,
                    deduplicate_players=False,
                )
            curr_matches = curr_matches_full[:top_k]

            excluded_from_hist: set[str] = {target.player_id}
            if exclude_current_top_n > 0:
                for curr_pos, _ in curr_matches_full[:exclude_current_top_n]:
                    excluded_from_hist.add(curr_player_ids[curr_pos])

            # 1. Historical scope (season < active_season, excluding target + top-N current players)
            if hist_scores_batch is not None:
                hist_matches = _select_top_k_unique_from_scores_numpy(
                    hist_scores_batch[local_i],
                    excluded_from_hist,
                    hist_player_ids,
                    top_k,
                    deduplicate_players=True,
                )
                for rank, (hist_pos, cos_sim) in enumerate(hist_matches, start=1):
                    cand_idx = historical_indices[hist_pos]
                    cand = records[cand_idx]
                    closest, diff_str = _explain_pair(
                        z_t, u_t, z_mat[cand_idx], u_mat[cand_idx], short_names
                    )
                    batch_out_rows.append(
                        [
                            target.record_id,
                            target.label,
                            pool_name,
                            "historical",
                            rank,
                            cand.record_id,
                            cand.player_id,
                            cand.label,
                            cand.position,
                            _format_similarity_pct(cos_sim),
                            _format_elo_gap(target.league_avg_elo, cand.league_avg_elo),
                            closest,
                            diff_str,
                        ]
                    )

            # 2. Current scope (strictly 1 qualified row per player in active_season)
            for rank, (curr_pos, cos_sim) in enumerate(curr_matches, start=1):
                cand_idx = current_indices[curr_pos]
                cand = records[cand_idx]
                closest, diff_str = _explain_pair(
                    z_t, u_t, z_mat[cand_idx], u_mat[cand_idx], short_names
                )
                batch_out_rows.append(
                    [
                        target.record_id,
                        target.label,
                        pool_name,
                        "current",
                        rank,
                        cand.record_id,
                        cand.player_id,
                        cand.label,
                        cand.position,
                        _format_similarity_pct(cos_sim),
                        _format_elo_gap(target.league_avg_elo, cand.league_avg_elo),
                        closest,
                        diff_str,
                    ]
                )

        writer.writerows(batch_out_rows)
        written_rows += len(batch_out_rows)

    return written_rows


def _dot_stdlib(a: list[float], b: list[float]) -> float:
    """Pure-Python dot product."""
    return sum(x * y for x, y in zip(a, b))


def _write_pool_similarities_stdlib(
    pool_name: str,
    records: list[PoolRecord],
    historical_indices: list[int],
    current_indices: list[int],
    features: tuple[str, ...],
    top_k: int,
    exclude_current_top_n: int,
    writer: Any,
) -> int:
    """Compute and stream Top-K historical + current similarities using pure Python stdlib."""
    n_rows = len(records)
    if n_rows == 0:
        return 0

    short_names = tuple(strip_domain_suffix(f) for f in features)
    z_mat, u_mat = standardize_and_normalize_stdlib(records, len(features))
    curr_select_k = max(top_k, exclude_current_top_n)
    written_rows = 0

    for target_idx, target in enumerate(records):
        z_t = z_mat[target_idx]
        u_t = u_mat[target_idx]

        # Compute current scope first so its top-N player_ids can be excluded from historical
        curr_scored: list[tuple[float, int]] = []
        for cand_idx in current_indices:
            cand = records[cand_idx]
            if cand.player_id == target.player_id:
                continue
            cos_sim = _dot_stdlib(u_t, u_mat[cand_idx])
            curr_scored.append((cos_sim, cand_idx))

        curr_ranked_full = sorted(
            curr_scored,
            key=lambda item: (-item[0], item[1]),
        )[:curr_select_k]
        curr_ranked = curr_ranked_full[:top_k]

        excluded_from_hist: set[str] = {target.player_id}
        if exclude_current_top_n > 0:
            for _, cand_idx in curr_ranked_full[:exclude_current_top_n]:
                excluded_from_hist.add(records[cand_idx].player_id)

        # 1. Historical scope: season < active_season, excluding target + top-N current players,
        #    keeping best season per similar_player_id
        best_by_player: dict[str, tuple[float, int]] = {}
        for cand_idx in historical_indices:
            cand = records[cand_idx]
            if cand.player_id in excluded_from_hist:
                continue
            cos_sim = _dot_stdlib(u_t, u_mat[cand_idx])
            prev = best_by_player.get(cand.player_id)
            if prev is None or cos_sim > prev[0] or (cos_sim == prev[0] and cand_idx < prev[1]):
                best_by_player[cand.player_id] = (cos_sim, cand_idx)

        hist_ranked = sorted(
            best_by_player.values(),
            key=lambda item: (-item[0], item[1]),
        )[:top_k]

        for rank, (cos_sim, cand_idx) in enumerate(hist_ranked, start=1):
            cand = records[cand_idx]
            closest, diff_str = _explain_pair(
                z_t, u_t, z_mat[cand_idx], u_mat[cand_idx], short_names
            )
            writer.writerow(
                [
                    target.record_id,
                    target.label,
                    pool_name,
                    "historical",
                    rank,
                    cand.record_id,
                    cand.player_id,
                    cand.label,
                    cand.position,
                    _format_similarity_pct(cos_sim),
                    _format_elo_gap(target.league_avg_elo, cand.league_avg_elo),
                    closest,
                    diff_str,
                ]
            )
            written_rows += 1

        # 2. Current scope: strictly 1 qualified row per player in active_season
        for rank, (cos_sim, cand_idx) in enumerate(curr_ranked, start=1):
            cand = records[cand_idx]
            closest, diff_str = _explain_pair(
                z_t, u_t, z_mat[cand_idx], u_mat[cand_idx], short_names
            )
            writer.writerow(
                [
                    target.record_id,
                    target.label,
                    pool_name,
                    "current",
                    rank,
                    cand.record_id,
                    cand.player_id,
                    cand.label,
                    cand.position,
                    _format_similarity_pct(cos_sim),
                    _format_elo_gap(target.league_avg_elo, cand.league_avg_elo),
                    closest,
                    diff_str,
                ]
            )
            written_rows += 1

    return written_rows


def build_similarity_top10(
    gold_file: Path,
    out_file: Path,
    *,
    top_k: int = DEFAULT_TOP_K,
    exclude_current_top_n: int = DEFAULT_EXCLUDE_CURRENT_TOP_N,
    active_season: int | None = None,
    min_feature_coverage: float = DEFAULT_MIN_FEATURE_COVERAGE,
    write_gzip: bool = False,
    force_stdlib: bool = False,
) -> SimilarityBuildSummary:
    """Run the full Gold -> Top-K Player Similarity pipeline."""
    if not gold_file.exists():
        raise FileNotFoundError(f"Gold CSV not found: {gold_file}")
    if top_k < 1:
        raise ValueError(f"top_k must be >= 1, got {top_k}")
    if exclude_current_top_n < 0:
        raise ValueError(f"exclude_current_top_n must be >= 0, got {exclude_current_top_n}")
    if not (0.0 < min_feature_coverage <= 1.0):
        raise ValueError(
            f"min_feature_coverage must be in (0.0, 1.0], got {min_feature_coverage}"
        )

    t0 = time.perf_counter()
    use_numpy = (np is not None) and (not force_stdlib)
    backend = "numpy" if use_numpy else "stdlib"

    outfield_records, goalkeeper_records, resolved_active_season, skipped_low_coverage = (
        load_gold_pools(
            gold_file,
            active_season=active_season,
            min_feature_coverage=min_feature_coverage,
        )
    )

    outfield_historical = select_historical_candidate_indices(
        outfield_records, resolved_active_season
    )
    gk_historical = select_historical_candidate_indices(
        goalkeeper_records, resolved_active_season
    )
    outfield_current = select_current_candidate_indices(outfield_records, resolved_active_season)
    gk_current = select_current_candidate_indices(goalkeeper_records, resolved_active_season)

    out_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = out_file.with_name(f"{out_file.name}.tmp")
    total_output_rows = 0

    try:
        with tmp_out.open("w", encoding="utf-8", newline="") as f_out:
            writer = csv.writer(f_out)
            writer.writerow(OUTPUT_COLUMNS)

            if use_numpy:
                total_output_rows += _write_pool_similarities_numpy(
                    "outfield",
                    outfield_records,
                    outfield_historical,
                    outfield_current,
                    OUTFIELD_FEATURES,
                    top_k,
                    exclude_current_top_n,
                    writer,
                )
                total_output_rows += _write_pool_similarities_numpy(
                    "goalkeeper",
                    goalkeeper_records,
                    gk_historical,
                    gk_current,
                    GOALKEEPER_FEATURES,
                    top_k,
                    exclude_current_top_n,
                    writer,
                )
            else:
                total_output_rows += _write_pool_similarities_stdlib(
                    "outfield",
                    outfield_records,
                    outfield_historical,
                    outfield_current,
                    OUTFIELD_FEATURES,
                    top_k,
                    exclude_current_top_n,
                    writer,
                )
                total_output_rows += _write_pool_similarities_stdlib(
                    "goalkeeper",
                    goalkeeper_records,
                    gk_historical,
                    gk_current,
                    GOALKEEPER_FEATURES,
                    top_k,
                    exclude_current_top_n,
                    writer,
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

    elapsed = time.perf_counter() - t0
    return SimilarityBuildSummary(
        backend=backend,
        active_season=resolved_active_season,
        top_k=top_k,
        exclude_current_top_n=exclude_current_top_n,
        min_feature_coverage=min_feature_coverage,
        outfield_targets=len(outfield_records),
        outfield_historical_candidates=len(outfield_historical),
        outfield_current_candidates=len(outfield_current),
        goalkeeper_targets=len(goalkeeper_records),
        goalkeeper_historical_candidates=len(gk_historical),
        goalkeeper_current_candidates=len(gk_current),
        skipped_low_coverage=skipped_low_coverage,
        total_output_rows=total_output_rows,
        elapsed_seconds=elapsed,
        out_file=out_file,
        out_file_bytes=out_bytes,
        gzip_file=gzip_path,
        gzip_file_bytes=gzip_bytes,
    )


def print_summary_report(summary: SimilarityBuildSummary) -> None:
    """Print a concise similarity build report to stdout."""
    total_targets = summary.outfield_targets + summary.goalkeeper_targets
    lines = [
        f"Similarity Top-{summary.top_k} built ({summary.backend}) in {summary.elapsed_seconds:.2f}s: "
        f"{summary.out_file} ({_format_bytes(summary.out_file_bytes)})",
        f"  - Active season: {summary.active_season} | Exclude current top-N from historical: {summary.exclude_current_top_n} | Min feature coverage: {summary.min_feature_coverage:.0%}",
        f"  - Targets: {total_targets:,} total "
        f"(outfield: {summary.outfield_targets:,}, goalkeeper: {summary.goalkeeper_targets:,}, "
        f"skipped low coverage: {summary.skipped_low_coverage:,})",
        f"  - Historical past pool (<{summary.active_season}): outfield={summary.outfield_historical_candidates:,}, "
        f"goalkeeper={summary.goalkeeper_historical_candidates:,}",
        f"  - Current active pool (=={summary.active_season}): outfield={summary.outfield_current_candidates:,}, "
        f"goalkeeper={summary.goalkeeper_current_candidates:,}",
        f"  - Total output rows: {summary.total_output_rows:,}",
    ]
    if summary.gzip_file is not None and summary.gzip_file_bytes is not None:
        lines.append(
            f"  - Gzip output: {summary.gzip_file} ({_format_bytes(summary.gzip_file_bytes)})"
        )
    print("\n".join(lines), flush=True)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Offline Gold player similarity pipeline producing normalized Top-K "
            "matches across historical and current scopes."
        ),
    )
    parser.add_argument(
        "--gold-file",
        type=Path,
        default=DEFAULT_GOLD_FILE,
        help="Input Gold CSV or .csv.gz path (default: data_lake/gold/player_season_club_gold.csv).",
    )
    parser.add_argument(
        "--out-file",
        type=Path,
        default=DEFAULT_OUT_FILE,
        help="Output similarity CSV path (default: data_lake/gold/player_similarity_top10.csv).",
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=DEFAULT_TOP_K,
        help="Number of top unique similar players per scope (default: 10).",
    )
    parser.add_argument(
        "--exclude-current-top-n",
        type=int,
        default=DEFAULT_EXCLUDE_CURRENT_TOP_N,
        help=(
            "Exclude similar_player_ids from the target's top-N current matches when "
            "selecting historical matches (default: 5)."
        ),
    )
    parser.add_argument(
        "--active-season",
        type=int,
        default=None,
        help=(
            "Active season year for current/historical scope filtering "
            "(default: max season_identity where is_current_season_identity == True)."
        ),
    )
    parser.add_argument(
        "--min-feature-coverage",
        type=float,
        default=DEFAULT_MIN_FEATURE_COVERAGE,
        help="Minimum fraction of non-null pool features required per row (default: 0.5).",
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
    summary = build_similarity_top10(
        gold_file=args.gold_file,
        out_file=args.out_file,
        top_k=args.top_k,
        exclude_current_top_n=args.exclude_current_top_n,
        active_season=args.active_season,
        min_feature_coverage=args.min_feature_coverage,
        write_gzip=args.gzip,
    )
    print_summary_report(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
