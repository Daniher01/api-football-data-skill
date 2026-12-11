# `api-football-data` — Football Player History Agent Skill

A portable, zero-dependency Python 3.10+ Agent Skill and CLI that extracts clean, season-club aggregated football player datasets from **API-Football v3** (`/players`, `/injuries`, `/teams/statistics`) enriched with **ClubElo** team and league strength ratings into a permanent **Bronze -> Gold Data Lake**.

Works seamlessly across **Linux, macOS, and Windows** with **Antigravity, Claude Code, Codex, Cursor**, or standalone in any terminal.

## Key Features

- **Zero third-party dependencies**: Built exclusively with the Python 3.10+ standard library.
- **Permanent Bronze Raw Data Lake (`data_lake/raw/`)**: Read-first, never-delete hierarchical JSON store partitioned by `season=<season>/league=<league_id>_<league_slug>/club=<team_id>_<club_slug>/`. Teammates automatically share `team_statistics.json` with `0` extra `/teams/statistics` API calls.
- **Offline $0 regeneration (`--offline`)**: Rebuilds the final Gold CSV (`data_lake/gold/<player-slug>_by_season.csv`) from `--raw-dir` and local ClubElo cache with `0` API calls and no `API_FOOTBALL_KEY` required.
- **Single clean Gold CSV by default**: Exports `data_lake/gold/<player-slug>_by_season.csv` with all **92 domain-suffixed columns** defined in [DATA_DICTIONARY.md](DATA_DICTIONARY.md).
- **Optional debug artifacts**: Pass `--debug-artifacts` to also export `<player-slug>_by_competition.csv` and `<player-slug>_sample_raw.json`.
- **Statistically sound aggregation**:
  - Minute-weighted average rating across competitions.
  - Recalculated season percentages (`_pct_`) from summed totals (never averaging percentages).
  - Automatic per-90 (`_p90_`) normalization for all countable volume metrics.
  - Official club competitions only by default (friendlies and national teams filtered out).
- **Injury vs. Suspension separation**: Distinguishes real injuries from disciplinary suspensions and clusters injury episodes using >14-day gaps.
- **Club context & relative shares**: Dominant formation, club win rate, GF/GA per game, clean sheet %, and player's share of club minutes, goals, G+A, and cards.
- **ClubElo enrichment**: Free mid-season Elo snapshots (`team_elo_elo`, `league_avg_elo_elo`, `team_vs_league_elo_diff_elo`) with fuzzy team matching and graceful fallback outside Europe.
- **Header-aware circuit breaker**: Skips plan-restricted seasons cleanly, respects per-minute/daily rate-limit headers, and saves partial progress if quota runs out.

## Data Lake Layout (Bronze -> Gold)

```text
data_lake/
├── raw/                                         # Bronze: permanent, read-first, never-delete cache
│   └── season=<season>/
│       ├── _no_records/
│       │   └── <player_id>_stats.json           # Empty-response marker (avoids re-fetching)
│       └── league=<league_id>_<league_slug>/
│           └── club=<team_id>_<club_slug>/
│               ├── team_statistics.json         # /teams/statistics (shared across teammates)
│               └── players/
│                   └── <player_id>_<player_slug>/
│                       ├── stats.json           # Raw /players response
│                       └── injuries.json        # Raw /injuries response
└── gold/                                        # Gold: final aggregated 92-column CSVs
    └── <player-slug>_by_season.csv
```

## Setup

1. Ensure Python 3.10+ is installed (`python3 --version`).
2. Obtain an API key from [API-Football](https://www.api-football.com/).
3. Configure `API_FOOTBALL_KEY` in your environment or copy `.env.example` to `.env`:

```bash
export API_FOOTBALL_KEY="your_api_key_here"
```

*(No API key is required when running in `--offline` mode.)*

## Usage

### Search for a player ID

```bash
python3 scripts/fetch_player_history.py --player "Julian Alvarez" --search-only
```

### Export season-club dataset (Bronze -> Gold)

```bash
python3 scripts/fetch_player_history.py --player-id 6009 --seasons 2022,2023,2024
```

Outputs:
- Bronze Raw Lake: `data_lake/raw/season=<season>/league=<league_id>_<league_slug>/club=<team_id>_<club_slug>/...`
- Gold CSV: `data_lake/gold/j-alvarez_by_season.csv`

### Regenerate Gold CSV offline ($0 cost, 0 API calls)

```bash
python3 scripts/fetch_player_history.py --player-id 6009 --offline
```

Automatically discovers all cached seasons in `data_lake/raw/` (or filter with `--seasons`) and rebuilds `data_lake/gold/j-alvarez_by_season.csv` without needing `API_FOOTBALL_KEY`.

### Export with debug artifacts (competition CSV + raw sample JSON)

```bash
python3 scripts/fetch_player_history.py --player-id 6009 --seasons 2022,2023,2024 --debug-artifacts
```

Outputs:
- `data_lake/gold/j-alvarez_by_season.csv`
- `data_lake/gold/j-alvarez_by_competition.csv`
- `data_lake/gold/j-alvarez_sample_raw.json`

### All CLI Flags

- `--player <name>`: Search by player name (or label output when combined with `--player-id`).
- `--player-id <id>`: Exact API-Football player ID.
- `--search-only`: List matching players without extracting stats.
- `--seasons <years>`: Comma-separated seasons (e.g. `2022,2023,2024`). Defaults to all available seasons (online) or all cached seasons (offline).
- `--raw-dir <path>`: Bronze Raw Data Lake root directory (default: `data_lake/raw`).
- `--out-dir <path>`: Gold output directory (default: `data_lake/gold`).
- `--offline`: Read only from `--raw-dir` and local ClubElo cache; 0 API calls, no `API_FOOTBALL_KEY` required.
- `--debug-artifacts`: Also write `*_by_competition.csv` and `*_sample_raw.json`.
- `--skip-injuries`: Skip `/injuries` enrichment.
- `--skip-team-context`: Skip `/teams/statistics` enrichment.
- `--skip-elo`: Skip ClubElo enrichment.
- `--include-international`: Include national team competitions.
- `--no-cache`: Bypass local disk cache and raw lake reads (never deletes existing files).
- `--no-wait`: Do not sleep when per-minute limit is hit; open circuit breaker instead.

## Scope & Limitations

API-Football v3 does **not** include event-level tracking or expected metrics. This skill intentionally does not fabricate `xG`, `npxG`, `xA`, `xT`, `PPDA`, progressive passes/carries, club possession %, or `(x, y)` heatmaps.

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT License — see [LICENSE](LICENSE).
