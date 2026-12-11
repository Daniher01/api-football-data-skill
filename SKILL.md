---
name: api-football-data
description: Extracts clean, season-club aggregated historical football player datasets from API-Football v3 (/players, /injuries, /teams/statistics) enriched with ClubElo ratings into a permanent Bronze Raw Data Lake (data_lake/raw/) and a 92-column Gold CSV (data_lake/gold/<player-slug>_by_season.csv), with --offline zero-cost regeneration. Use whenever the user asks to extract, download, or build historical football player statistics via API-Football.
---

# `api-football-data`

Cross-OS, zero-dependency Python 3.10+ Agent Skill for extracting structured historical player datasets from **API-Football v3** enriched with **ClubElo** competitive strength ratings.

Works in Antigravity, Claude Code, Codex, Cursor, or any terminal environment with Python 3.10+.

## Prerequisites

- **Python 3.10+** (standard library only; no `pip install` required).
- **`API_FOOTBALL_KEY`** environment variable set in your shell (or placed in a `.env` file in the current working directory) for online fetches.
  - Never hardcode or print the API key. If `API_FOOTBALL_KEY` is missing during an online run, stop and instruct the user to set it.
  - Not required when running with `--offline`.

## Data Lake Architecture (Bronze -> Gold)

Every online fetch persists immutable raw API-Football JSON responses into a permanent, read-first, never-delete **Bronze Raw Data Lake** (`data_lake/raw/`), then aggregates them into the **Gold** CSV (`data_lake/gold/<player-slug>_by_season.csv`):

```text
data_lake/
├── raw/                                         # Bronze: permanent, read-first, never-delete cache
│   └── season=<season>/
│       ├── _no_records/
│       │   └── <player_id>_stats.json           # Empty-response marker (prevents re-fetching)
│       └── league=<league_id>_<league_slug>/
│           └── club=<team_id>_<club_slug>/
│               ├── team_statistics.json         # /teams/statistics (shared across all teammates!)
│               └── players/
│                   └── <player_id>_<player_slug>/
│                       ├── stats.json           # Raw /players response
│                       └── injuries.json        # Raw /injuries response
└── gold/                                        # Gold: clean aggregated 92-column CSVs
    └── <player-slug>_by_season.csv
```

- **Read-first**: Before calling API-Football, the CLI checks `RawDataLakeStore` for `stats.json`, `injuries.json`, and `team_statistics.json`.
- **Teammate reuse**: `team_statistics.json` is stored at the club-season level, so fetching a second player from the same club costs `0` `/teams/statistics` API calls.
- **Zero-cost offline regeneration**: Pass `--offline` to rebuild `<out-dir>/<player-slug>_by_season.csv` exclusively from `--raw-dir` and local ClubElo cache with `0` API calls and no `API_FOOTBALL_KEY`.

## Workflow

### 1. Resolve the Player ID (when the user gives a name)

Run `--search-only` first when a player name might be ambiguous:

```bash
python3 scripts/fetch_player_history.py --player "Julian Alvarez" --search-only
```

Review the printed table (`ID`, `Name`, `Age`, `Nationality`, `Birth Date`) and select the exact `--player-id`.

### 2. Extract the Player-Season-Club Dataset

By default, the CLI persists raw JSON to `data_lake/raw/` and exports **only** the final aggregated Gold CSV: `data_lake/gold/<player-slug>_by_season.csv` (92 columns matching `DATA_DICTIONARY.md`).

```bash
# All available seasons (auto-skips plan-restricted seasons)
python3 scripts/fetch_player_history.py --player-id 6009

# Specific seasons (recommended on Free plans)
python3 scripts/fetch_player_history.py --player-id 6009 --seasons 2022,2023,2024

# Regenerate Gold CSV offline at $0 cost (no API_FOOTBALL_KEY needed)
python3 scripts/fetch_player_history.py --player-id 6009 --offline
```

### Optional Flags

| Flag | Purpose |
| --- | --- |
| `--seasons 2022,2023,2024` | Fetch/process only the specified season start years. |
| `--raw-dir <path>` | Bronze Raw Data Lake directory (default: `data_lake/raw`). |
| `--out-dir <path>` | Gold output directory (default: `data_lake/gold`). |
| `--offline` | Read only from `--raw-dir` (auto-discovers cached seasons if `--seasons` omitted) + local ClubElo cache; 0 API calls, no `API_FOOTBALL_KEY` required. |
| `--debug-artifacts` | Also export `<player-slug>_by_competition.csv` and `<player-slug>_sample_raw.json`. |
| `--skip-injuries` | Skip `/injuries` requests (saves 1 request per season). |
| `--skip-team-context` | Skip `/teams/statistics` requests (saves 1 request per club-season). |
| `--skip-elo` | Skip ClubElo enrichment. |
| `--include-international` | Include national team competitions (friendlies remain excluded). |
| `--no-cache` | Bypass local disk cache and Bronze raw lake reads (still never deletes existing files). |
| `--no-wait` | Open circuit breaker immediately instead of sleeping when per-minute limit is reached. |

## Output Schema

Every column in `<player-slug>_by_season.csv` uses an explicit domain suffix (see `DATA_DICTIONARY.md` for the complete 92-column specification):

- `_identity` — Player, club, season, age, primary league, and competitions count.
- `_participation` — Appearances, lineups, minutes, bench, captaincy, and minute-weighted rating.
- `_offensive` — Goals, assists, shots, passes, key passes, dribbles, penalties, plus `_p90_` and recalculated `_pct_` ratios.
- `_defensive` — Tackles, blocks, interceptions, duels, cards, and goalkeeper stats, plus `_p90_` and `_pct_`.
- `_availability` — Injuries separated from suspensions, estimated injury episodes (>14-day gaps), reasons, and availability rate.
- `_club_context` & `_club_share` — Dominant formation, club W-D-L/GF/GA/CS%, and player's relative share of club minutes, goals, G+A, and cards in the primary league.
- `_elo` — ClubElo team rating, league average Elo, and team-vs-league Elo differential.

## Quotas, Caching & Circuit Breaker

- **Free vs. Paid plans**: API-Football Free plans restrict historical seasons (typically a rolling 3-season window) and cap daily/per-minute requests. Plan-restricted seasons raise `PlanRestrictionError` and are skipped cleanly **without** wasting retries or tripping the circuit breaker.
- **Two-tier caching**: The permanent Bronze Raw Data Lake (`data_lake/raw/`) is always checked first; `~/.cache/api-football-data/` caches auxiliary endpoints (`/players/seasons`, `/players/profiles`, and ClubElo snapshots). Error responses are never cached.
- **Header-aware circuit breaker**: Tracks `x-ratelimit-remaining` and `x-ratelimit-requests-remaining`. If per-minute quota reaches `0`, the client sleeps cleanly until window reset (unless `--no-wait` is set). If daily quota drops to `<= 1` or HTTP `429`/`5xx` persists, the circuit breaker opens, stops further API calls, and **saves all seasons already fetched**.

## Explicit Scope Boundary (Do NOT Fabricate)

API-Football v3 does **NOT** provide the following metrics. Never invent, estimate, or hallucinate them:

- `xG`, `npxG`, `xA`, big chances created
- `xT`, progressive passes/carries, club average possession (needed for PAdj)
- `PPDA`, defensive line height, or `(x, y)` event/touch heatmaps
