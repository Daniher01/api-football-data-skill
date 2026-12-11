"""ClubElo enrichment client with local disk cache and fuzzy team name matching."""

from __future__ import annotations

import csv
import difflib
import io
import re
import unicodedata
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


CLUBELO_BASE_URL = "http://api.clubelo.com"
CLUBELO_FALLBACK_LEVELS_URL = (
    "https://github.com/tonyelhabr/club-rankings/releases/download/"
    "club-rankings/clubelo-club-rankings.csv"
)
DEFAULT_CLUBELO_CACHE_DIR = Path.home() / ".cache" / "api-football-data" / "clubelo"

# Common API-Football team name -> ClubElo club name aliases (normalized keys)
TEAM_ALIASES: dict[str, str] = {
    "paris saint germain": "Paris SG",
    "paris sg": "Paris SG",
    "psg": "Paris SG",
    "barcelona": "Barcelona",
    "real madrid": "Real Madrid",
    "river plate": "River Plate",
    "manchester city": "Man City",
    "manchester united": "Man United",
    "atletico madrid": "Atletico",
    "atletico de madrid": "Atletico",
    "bayern munich": "Bayern",
    "bayern munchen": "Bayern",
    "borussia dortmund": "Dortmund",
    "bayer leverkusen": "Leverkusen",
    "rb leipzig": "RB Leipzig",
    "inter": "Inter",
    "inter milan": "Inter",
    "internazionale": "Inter",
    "milan": "Milan",
    "juventus": "Juventus",
    "napoli": "Napoli",
    "roma": "Roma",
    "lazio": "Lazio",
    "atalanta": "Atalanta",
    "fiorentina": "Fiorentina",
    "arsenal": "Arsenal",
    "liverpool": "Liverpool",
    "chelsea": "Chelsea",
    "tottenham": "Tottenham",
    "tottenham hotspur": "Tottenham",
    "newcastle": "Newcastle",
    "newcastle united": "Newcastle",
    "aston villa": "Aston Villa",
    "west ham": "West Ham",
    "west ham united": "West Ham",
    "brighton": "Brighton",
    "brighton hove albion": "Brighton",
    "wolverhampton wanderers": "Wolves",
    "wolves": "Wolves",
    "nottingham forest": "Forest",
    "leicester": "Leicester",
    "leicester city": "Leicester",
    "athletic club": "Bilbao",
    "athletic bilbao": "Bilbao",
    "real sociedad": "Sociedad",
    "real betis": "Betis",
    "sevilla": "Sevilla",
    "valencia": "Valencia",
    "villarreal": "Villarreal",
    "celta vigo": "Celta",
    "olympique lyonnais": "Lyon",
    "lyon": "Lyon",
    "olympique marseille": "Marseille",
    "marseille": "Marseille",
    "monaco": "Monaco",
    "lille": "Lille",
    "nice": "Nice",
    "rennes": "Rennes",
    "stade rennais": "Rennes",
    "benfica": "Benfica",
    "porto": "Porto",
    "sporting cp": "Sporting",
    "sporting lisbon": "Sporting",
    "ajax": "Ajax",
    "psv eindhoven": "PSV",
    "psv": "PSV",
    "feyenoord": "Feyenoord",
    "celtic": "Celtic",
    "rangers": "Rangers",
    "galatasaray": "Galatasaray",
    "fenerbahce": "Fenerbahce",
    "besiktas": "Besiktas",
    "shakhtar donetsk": "Shakhtar",
    "dynamo kyiv": "Dynamo Kyiv",
    "red bull salzburg": "Salzburg",
    "salzburg": "Salzburg",
}

_STRIP_TOKENS = {
    "fc",
    "cf",
    "sc",
    "ac",
    "as",
    "ud",
    "cd",
    "rc",
    "rcd",
    "sv",
    "tsv",
    "vfb",
    "vfl",
    "fk",
    "sk",
    "bsc",
    "ssc",
    "us",
    "sl",
    "ca",
    "sd",
    "afc",
    "cfc",
    "club",
    "de",
    "futbol",
    "football",
    "calcio",
    "sporting",
}


def normalize_team_name(name: str, strip_tokens: bool = True) -> str:
    """Normalize a football club name by stripping accents, punctuation, and optional common prefixes/suffixes."""
    if not name:
        return ""
    decomposed = unicodedata.normalize("NFKD", name)
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    lowered = ascii_only.lower()
    cleaned = re.sub(r"[^a-z0-9\s]", " ", lowered)
    tokens = cleaned.split()
    if strip_tokens:
        filtered = [t for t in tokens if t not in _STRIP_TOKENS]
        if filtered:
            tokens = filtered
    return " ".join(tokens)


@dataclass
class ClubEloRecord:
    """Single row from a ClubElo snapshot CSV."""

    rank: int | None
    club: str
    country: str
    level: int
    elo: float


@dataclass
class ClubEloClient:
    """Fetches and caches mid-season ClubElo snapshots and resolves club/league Elo metrics."""

    cache_dir: Path = field(default_factory=lambda: DEFAULT_CLUBELO_CACHE_DIR)
    use_cache: bool = True
    offline: bool = False
    timeout: int = 5
    match_cutoff: float = 0.78
    _live_available: bool = field(default=True, repr=False)
    _snapshot_cache: dict[int, list[ClubEloRecord]] = field(default_factory=dict, repr=False)
    _fallback_by_date: dict[str, list[ClubEloRecord]] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        self.cache_dir = Path(self.cache_dir)
        if self.use_cache:
            self.cache_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _mid_season_date(season: int) -> str:
        """Return mid-season date string (YYYY-01-15) for a European season starting in `season`."""
        return f"{season + 1}-01-15"

    def _snapshot_cache_path(self, season: int) -> Path:
        return self.cache_dir / f"{self._mid_season_date(season)}.csv"

    def _fetch_raw_csv(self, season: int) -> str | None:
        cache_path = self._snapshot_cache_path(season)
        if self.use_cache and cache_path.is_file():
            try:
                return cache_path.read_text(encoding="utf-8")
            except OSError:
                pass

        if self.offline or not self._live_available:
            return None

        url = f"{CLUBELO_BASE_URL}/{self._mid_season_date(season)}"
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "api-football-data-skill/1.0"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                text = resp.read().decode("utf-8", errors="replace")
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError):
            self._live_available = False
            return None

        if "Club" not in text or "Elo" not in text:
            return None

        if self.use_cache:
            try:
                self.cache_dir.mkdir(parents=True, exist_ok=True)
                cache_path.write_text(text, encoding="utf-8")
            except OSError:
                pass

        return text

    def _load_fallback_archive(self) -> dict[str, list[ClubEloRecord]]:
        """Download (once) and index the GitHub ClubElo archive CSV by YYYY-MM-DD date."""
        if self._fallback_by_date is not None:
            return self._fallback_by_date

        archive_path = self.cache_dir / "fallback_clubelo_levels.csv"
        if not (self.use_cache and archive_path.is_file() and archive_path.stat().st_size > 1000):
            if self.offline:
                self._fallback_by_date = {}
                return self._fallback_by_date
            req = urllib.request.Request(
                CLUBELO_FALLBACK_LEVELS_URL,
                headers={"User-Agent": "api-football-data-skill/1.0"},
                method="GET",
            )
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    text = resp.read().decode("utf-8", errors="replace")
                if "Club,Country,Level" in text[:160]:
                    if self.use_cache:
                        self.cache_dir.mkdir(parents=True, exist_ok=True)
                        archive_path.write_text(text, encoding="utf-8")
                else:
                    self._fallback_by_date = {}
                    return self._fallback_by_date
            except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError):
                self._fallback_by_date = {}
                return self._fallback_by_date
        else:
            text = archive_path.read_text(encoding="utf-8", errors="replace")

        by_date: dict[str, list[ClubEloRecord]] = {}
        reader = csv.DictReader(io.StringIO(text))
        for row in reader:
            dstr = (row.get("date") or "").strip()[:10]
            club = (row.get("Club") or "").strip()
            country = (row.get("Country") or "").strip()
            elo_raw = (row.get("Elo") or "").strip()
            level_raw = (row.get("Level") or "").strip()
            if not dstr or not club or not elo_raw:
                continue
            try:
                elo = float(elo_raw)
                level = int(float(level_raw)) if level_raw else 1
            except ValueError:
                continue
            by_date.setdefault(dstr, []).append(
                ClubEloRecord(rank=None, club=club, country=country, level=level, elo=elo)
            )
        self._fallback_by_date = by_date
        return by_date

    def _get_fallback_snapshot(self, season: int) -> list[ClubEloRecord]:
        by_date = self._load_fallback_archive()
        if not by_date:
            return []
        target = self._mid_season_date(season)
        # Pick closest date <= target (or nearest overall within same year window)
        dates = sorted(by_date.keys())
        best = min(dates, key=lambda d: abs(int(d.replace("-", "")) - int(target.replace("-", ""))))
        return by_date.get(best, [])

    @staticmethod
    def parse_csv(raw_csv: str) -> list[ClubEloRecord]:
        """Parse ClubElo CSV text into ClubEloRecord objects."""
        records: list[ClubEloRecord] = []
        reader = csv.DictReader(io.StringIO(raw_csv))
        for row in reader:
            club = (row.get("Club") or "").strip()
            country = (row.get("Country") or "").strip()
            elo_raw = (row.get("Elo") or "").strip()
            level_raw = (row.get("Level") or "").strip()
            rank_raw = (row.get("Rank") or "").strip()
            if not club or not elo_raw:
                continue
            try:
                elo = float(elo_raw)
            except ValueError:
                continue
            try:
                level = int(level_raw) if level_raw else 1
            except ValueError:
                level = 1
            try:
                rank = int(rank_raw) if rank_raw and rank_raw.lower() != "none" else None
            except ValueError:
                rank = None
            records.append(ClubEloRecord(rank=rank, club=club, country=country, level=level, elo=elo))
        return records

    def get_snapshot(self, season: int) -> list[ClubEloRecord]:
        """Return parsed ClubElo records for a given season snapshot, with GitHub archive fallback."""
        if season in self._snapshot_cache:
            return self._snapshot_cache[season]
        raw = self._fetch_raw_csv(season)
        records = self.parse_csv(raw) if raw else self._get_fallback_snapshot(season)
        self._snapshot_cache[season] = records
        return records

    def lookup_team_elo(self, team_name: str, season: int) -> dict[str, float | None]:
        """Look up team Elo, league average Elo, and team-vs-league Elo diff for a season."""
        empty: dict[str, float | None] = {
            "team_elo_elo": None,
            "league_avg_elo_elo": None,
            "team_vs_league_elo_diff_elo": None,
        }
        if not team_name:
            return empty

        records = self.get_snapshot(season)
        if not records:
            return empty

        matched = self._match_record(team_name, records)
        if matched is None:
            return empty

        same_league = [
            r.elo for r in records
            if r.country == matched.country and r.level == matched.level
        ]
        team_elo = round(matched.elo, 1)
        if same_league:
            league_avg = round(sum(same_league) / len(same_league), 1)
            diff = round(team_elo - league_avg, 1)
        else:
            league_avg = None
            diff = None

        return {
            "team_elo_elo": team_elo,
            "league_avg_elo_elo": league_avg,
            "team_vs_league_elo_diff_elo": diff,
        }

    def _match_record(self, team_name: str, records: list[ClubEloRecord]) -> ClubEloRecord | None:
        # Build lookup maps
        exact_map: dict[str, ClubEloRecord] = {}
        norm_map: dict[str, ClubEloRecord] = {}
        for rec in records:
            exact_key = rec.club.strip().lower()
            exact_map.setdefault(exact_key, rec)
            norm_key = normalize_team_name(rec.club)
            if norm_key:
                norm_map.setdefault(norm_key, rec)

        raw_lower = team_name.strip().lower()
        if raw_lower in exact_map:
            return exact_map[raw_lower]

        norm_full = normalize_team_name(team_name, strip_tokens=False)
        norm_stripped = normalize_team_name(team_name, strip_tokens=True)

        # Check explicit alias map first
        for candidate in (norm_full, norm_stripped):
            alias_target = TEAM_ALIASES.get(candidate)
            if alias_target:
                alias_lower = alias_target.lower()
                if alias_lower in exact_map:
                    return exact_map[alias_lower]
                alias_norm = normalize_team_name(alias_target)
                if alias_norm in norm_map:
                    return norm_map[alias_norm]

        if norm_stripped in norm_map:
            return norm_map[norm_stripped]
        if norm_full in norm_map:
            return norm_map[norm_full]

        # Fuzzy match with difflib
        candidates = list(norm_map.keys())
        for query in (norm_stripped, norm_full):
            if not query:
                continue
            matches = difflib.get_close_matches(query, candidates, n=1, cutoff=self.match_cutoff)
            if matches:
                return norm_map[matches[0]]

        return None
