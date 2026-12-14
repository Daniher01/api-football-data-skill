"""Offline Transfermarkt enrichment client (dcaribou/transfermarkt-datasets, CC0)."""

from __future__ import annotations

import bisect
import csv
import gzip
import os
import re
import shutil
import sys
import unicodedata
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


TRANSFERMARKT_PLAYERS_URL = (
    "https://pub-e682421888d945d684bcae8890b0ec20.r2.dev/data/players.csv.gz"
)
TRANSFERMARKT_VALUATIONS_URL = (
    "https://pub-e682421888d945d684bcae8890b0ec20.r2.dev/data/player_valuations.csv.gz"
)

VALID_FEET = frozenset({"left", "right", "both"})

_CLUB_STOPWORDS = frozenset(
    {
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
        "del",
        "la",
        "el",
        "los",
        "las",
        "futbol",
        "football",
        "calcio",
        "sporting",
        "s",
        "p",
        "a",
        "spa",
        "sa",
        "sad",
        "gmbh",
        "ev",
        "ag",
    }
)


def empty_market_record() -> dict[str, Any]:
    """Return the default unmatched Transfermarkt enrichment payload."""
    return {
        "preferred_foot_identity": "unknown",
        "sub_position_identity": None,
        "market_value_eur_market": None,
        "contract_expiration_date_market": None,
    }


def normalize_text(text: str | None) -> str:
    """Fold Unicode accents to ASCII, lowercase, and keep alphanumeric tokens separated by spaces."""
    if not text:
        return ""
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    lowered = ascii_only.lower()
    cleaned = re.sub(r"[^a-z0-9]+", " ", lowered)
    return cleaned.strip()


def normalize_tokens(text: str | None) -> list[str]:
    """Return normalized alphanumeric tokens for a name or club string."""
    norm = normalize_text(text)
    return norm.split() if norm else []


def normalize_club_tokens(club_name: str | None) -> frozenset[str]:
    """Return normalized club tokens with generic legal/football stopwords stripped."""
    tokens = normalize_tokens(club_name)
    if not tokens:
        return frozenset()
    filtered = [t for t in tokens if t not in _CLUB_STOPWORDS]
    return frozenset(filtered if filtered else tokens)


def normalize_date(raw: str | None) -> str | None:
    """Extract a validated YYYY-MM-DD date string (stripping any trailing time component)."""
    if not raw:
        return None
    text = raw.strip()
    if len(text) < 10:
        return None
    date_part = text[:10]
    if (
        date_part[4] == "-"
        and date_part[7] == "-"
        and date_part[0:4].isdigit()
        and date_part[5:7].isdigit()
        and date_part[8:10].isdigit()
    ):
        return date_part
    return None


def _parse_positive_int(raw: str | None) -> int | None:
    if not raw:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        value = int(float(text))
    except ValueError:
        return None
    return value if value > 0 else None


def _parse_int(raw: str | None) -> int | None:
    if not raw:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def _normalize_foot(raw: str | None) -> str:
    if not raw:
        return "unknown"
    cleaned = raw.strip().lower()
    return cleaned if cleaned in VALID_FEET else "unknown"


@dataclass(slots=True)
class TransfermarktPlayer:
    """Indexed player profile from Transfermarkt players.csv.gz."""

    player_id: int
    name: str
    norm_name: str
    name_tokens: tuple[str, ...]
    first_tokens: tuple[str, ...]
    last_tokens: tuple[str, ...]
    dob: str | None
    last_season: int | None
    sub_position: str | None
    foot: str
    contract_expiration_date: str | None
    current_club_tokens: frozenset[str]
    market_value_in_eur: int | None


@dataclass
class TransfermarktClient:
    """Offline Transfermarkt matcher and historical market-value lookup client."""

    data_dir: Path | None = None
    raw_dir: Path | None = None
    allow_download: bool = True
    offline: bool = False
    timeout: int = 60
    _loaded: bool = field(default=False, init=False, repr=False)
    _by_dob: dict[str, list[TransfermarktPlayer]] = field(default_factory=dict, init=False, repr=False)
    _by_norm_name: dict[str, list[TransfermarktPlayer]] = field(default_factory=dict, init=False, repr=False)
    _valuations_dates: dict[int, list[str]] = field(default_factory=dict, init=False, repr=False)
    _valuations_values: dict[int, list[int]] = field(default_factory=dict, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.data_dir is not None:
            self.data_dir = Path(self.data_dir)
        elif self.raw_dir is not None:
            self.data_dir = Path(self.raw_dir) / "_transfermarkt"
        else:
            self.data_dir = Path("data_lake") / "raw" / "_transfermarkt"

    @property
    def players_path(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "players.csv.gz"

    @property
    def valuations_path(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "player_valuations.csv.gz"

    def _download_atomic(self, url: str, dest: Path) -> bool:
        """Download a file atomically via a temporary sibling file and os.replace."""
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = dest.with_name(f".{dest.name}.{os.getpid()}.tmp")
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "api-football-data-skill/1.0"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp, tmp_path.open("wb") as out_fh:
                shutil.copyfileobj(resp, out_fh, length=65536)
            os.replace(tmp_path, dest)
            return True
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError) as exc:
            print(f"[warn] Failed to download Transfermarkt dataset {url}: {exc}", file=sys.stderr)
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            return False

    def _ensure_files(self) -> bool:
        """Ensure Bronze Transfermarkt .csv.gz files exist locally, downloading if permitted."""
        players_ok = self.players_path.is_file() and self.players_path.stat().st_size > 0
        valuations_ok = self.valuations_path.is_file() and self.valuations_path.stat().st_size > 0

        if players_ok and valuations_ok:
            return True

        if self.offline or not self.allow_download:
            return players_ok

        if not players_ok:
            players_ok = self._download_atomic(TRANSFERMARKT_PLAYERS_URL, self.players_path)
        if not valuations_ok:
            self._download_atomic(TRANSFERMARKT_VALUATIONS_URL, self.valuations_path)

        return players_ok

    def ensure_loaded(self) -> None:
        """Lazily load and index players.csv.gz and player_valuations.csv.gz into memory."""
        if self._loaded:
            return
        self._loaded = True

        if not self._ensure_files():
            return

        self._load_players(self.players_path)
        if self.valuations_path.is_file() and self.valuations_path.stat().st_size > 0:
            self._load_valuations(self.valuations_path)

    def _load_players(self, path: Path) -> None:
        try:
            with gzip.open(path, "rt", encoding="utf-8", errors="replace", newline="") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    tm_id = _parse_int(row.get("player_id"))
                    if tm_id is None:
                        continue

                    raw_name = (row.get("name") or "").strip()
                    first_name = (row.get("first_name") or "").strip()
                    last_name = (row.get("last_name") or "").strip()
                    if not raw_name:
                        raw_name = f"{first_name} {last_name}".strip()
                    norm_name = normalize_text(raw_name)
                    if not norm_name:
                        continue

                    dob = normalize_date(row.get("date_of_birth"))
                    sub_pos = (row.get("sub_position") or "").strip() or None
                    foot = _normalize_foot(row.get("foot"))
                    contract_exp = normalize_date(row.get("contract_expiration_date"))
                    last_season = _parse_int(row.get("last_season"))
                    market_val = _parse_positive_int(row.get("market_value_in_eur"))
                    club_tokens = normalize_club_tokens(row.get("current_club_name"))

                    player = TransfermarktPlayer(
                        player_id=tm_id,
                        name=raw_name,
                        norm_name=norm_name,
                        name_tokens=tuple(norm_name.split()),
                        first_tokens=tuple(normalize_tokens(first_name)),
                        last_tokens=tuple(normalize_tokens(last_name)),
                        dob=dob,
                        last_season=last_season,
                        sub_position=sub_pos,
                        foot=foot,
                        contract_expiration_date=contract_exp,
                        current_club_tokens=club_tokens,
                        market_value_in_eur=market_val,
                    )

                    if dob:
                        self._by_dob.setdefault(dob, []).append(player)
                    self._by_norm_name.setdefault(norm_name, []).append(player)
        except (OSError, gzip.BadGzipFile, csv.Error) as exc:
            print(f"[warn] Failed to read Transfermarkt players file {path}: {exc}", file=sys.stderr)

    def _load_valuations(self, path: Path) -> None:
        grouped: dict[int, list[tuple[str, int]]] = {}
        try:
            with gzip.open(path, "rt", encoding="utf-8", errors="replace", newline="") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    tm_id = _parse_int(row.get("player_id"))
                    if tm_id is None:
                        continue
                    val_date = normalize_date(row.get("date"))
                    val_eur = _parse_positive_int(row.get("market_value_in_eur"))
                    if val_date is None or val_eur is None:
                        continue
                    grouped.setdefault(tm_id, []).append((val_date, val_eur))
        except (OSError, gzip.BadGzipFile, csv.Error) as exc:
            print(f"[warn] Failed to read Transfermarkt valuations file {path}: {exc}", file=sys.stderr)
            return

        for tm_id, pairs in grouped.items():
            pairs.sort(key=lambda item: item[0])
            self._valuations_dates[tm_id] = [p[0] for p in pairs]
            self._valuations_values[tm_id] = [p[1] for p in pairs]

    @staticmethod
    def _pick_best_candidate(
        matches: list[TransfermarktPlayer],
        club_tokens: frozenset[str],
    ) -> TransfermarktPlayer:
        if len(matches) == 1:
            return matches[0]
        if club_tokens:
            scored = [
                (len(club_tokens & cand.current_club_tokens), cand.market_value_in_eur or 0, cand)
                for cand in matches
            ]
            scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
            if scored[0][0] > 0:
                return scored[0][2]
        return max(matches, key=lambda cand: (cand.last_season or 0, cand.market_value_in_eur or 0))

    @staticmethod
    def _is_abbreviated_match(q_tokens: list[str], cand: TransfermarktPlayer) -> bool:
        """Match abbreviated API-Football names like 'L. Messi' or 'R. Burki' against full TM names."""
        if len(q_tokens) < 2:
            return False
        first_tok = q_tokens[0]
        if len(first_tok) != 1:
            return False

        surname_tokens = tuple(q_tokens[1:])
        cand_tokens = cand.name_tokens
        if len(cand_tokens) < 2:
            return False

        # First initial must match candidate's first token (or explicit first_name token)
        initial_ok = cand_tokens[0].startswith(first_tok) or (
            bool(cand.first_tokens) and cand.first_tokens[0].startswith(first_tok)
        )
        if not initial_ok:
            return False

        # Exact trailing surname match (e.g. 'l messi' -> 'lionel messi', 'k de bruyne' -> 'kevin de bruyne')
        if len(cand_tokens) >= len(surname_tokens) and cand_tokens[-len(surname_tokens):] == surname_tokens:
            return True

        # Explicit last_name match (e.g. 'a di maria' -> last_name 'di maria')
        if cand.last_tokens and cand.last_tokens == surname_tokens:
            return True

        # Multi-part surname where all query surname tokens appear after the first token
        # and the final surname token matches (handles middle names in TM)
        rest_set = set(cand_tokens[1:])
        if all(tok in rest_set for tok in surname_tokens):
            return True

        return False

    def _match_player(
        self,
        player_name: str | None,
        birth_date: str | None,
        team_name: str | None,
    ) -> TransfermarktPlayer | None:
        q_norm = normalize_text(player_name)
        q_tokens = q_norm.split() if q_norm else []
        if not q_tokens:
            return None

        q_dob = normalize_date(birth_date)
        club_tokens = normalize_club_tokens(team_name)

        if q_dob is not None:
            candidates = self._by_dob.get(q_dob)
            if not candidates:
                return None

            # 1. Exact normalized full name match
            exact = [c for c in candidates if c.norm_name == q_norm]
            if exact:
                return self._pick_best_candidate(exact, club_tokens)

            # 2. Abbreviated-name match (e.g. "L. Messi" -> "Lionel Messi")
            abbrev = [c for c in candidates if self._is_abbreviated_match(q_tokens, c)]
            if abbrev:
                return self._pick_best_candidate(abbrev, club_tokens)

            # 3. Single-token / nickname match or token subset among same-DOB candidates
            q_set = set(q_tokens)
            if len(q_tokens) == 1:
                nick = [c for c in candidates if q_tokens[0] in c.name_tokens]
                if len(nick) == 1:
                    return nick[0]
                if len(nick) > 1 and club_tokens:
                    club_nick = [c for c in nick if club_tokens & c.current_club_tokens]
                    if len(club_nick) == 1:
                        return club_nick[0]
            else:
                subset = [
                    c
                    for c in candidates
                    if q_set.issubset(c.name_tokens) or set(c.name_tokens).issubset(q_set)
                ]
                if len(subset) == 1:
                    return subset[0]
                if len(subset) > 1:
                    return self._pick_best_candidate(subset, club_tokens)

            # 4. Club name token overlap among same-DOB candidates if name tokens partially overlap
            if club_tokens:
                partial_with_club: list[tuple[int, int, TransfermarktPlayer]] = []
                for cand in candidates:
                    club_overlap = len(club_tokens & cand.current_club_tokens)
                    if club_overlap == 0:
                        continue
                    name_overlap = len(q_set & set(cand.name_tokens))
                    if name_overlap > 0:
                        partial_with_club.append((name_overlap, club_overlap, cand))
                if partial_with_club:
                    partial_with_club.sort(
                        key=lambda item: (item[0], item[1], item[2].market_value_in_eur or 0),
                        reverse=True,
                    )
                    return partial_with_club[0][2]

            return None

        # Fallback ONLY when birth_date is missing: exact normalized full-name index if unique
        by_name = self._by_norm_name.get(q_norm)
        if not by_name:
            return None
        if len(by_name) == 1:
            return by_name[0]
        if club_tokens:
            club_hits = [c for c in by_name if club_tokens & c.current_club_tokens]
            if len(club_hits) == 1:
                return club_hits[0]
        return None

    def _lookup_market_value(self, player: TransfermarktPlayer, season: int) -> int | None:
        """Resolve EUR market value for (player, season) using the historical valuation curve."""
        window_start = f"{season}-07-01"
        window_end = f"{season + 1}-06-30"
        # 18 months prior to window_end (YYYY+1-06-30 -> YYYY-1-12-30)
        prior_cutoff = f"{season - 1}-12-30"

        dates = self._valuations_dates.get(player.player_id)
        values = self._valuations_values.get(player.player_id)

        if dates and values:
            idx = bisect.bisect_right(dates, window_end) - 1
            if idx >= 0:
                best_date = dates[idx]
                # 1. Exact season window [season-07-01, (season+1)-06-30]
                if best_date >= window_start:
                    return values[idx]
                # 2. Closest prior valuation up to 18 months before (season+1)-06-30
                if best_date >= prior_cutoff:
                    return values[idx]

        # 3. Fallback to players.csv.gz current market_value_in_eur for latest/current seasons
        if (player.last_season is not None and season >= player.last_season) or season >= 2025:
            return player.market_value_in_eur

        return None

    def lookup_player_season(
        self,
        player_name: str | None,
        birth_date: str | None,
        team_name: str | None,
        season: int,
    ) -> dict[str, Any]:
        """Look up Transfermarkt identity & market enrichment for a player-club-season record."""
        self.ensure_loaded()
        matched = self._match_player(
            player_name=player_name,
            birth_date=birth_date,
            team_name=team_name,
        )
        if matched is None:
            return empty_market_record()

        market_value = self._lookup_market_value(matched, season)
        return {
            "preferred_foot_identity": matched.foot,
            "sub_position_identity": matched.sub_position,
            "market_value_eur_market": market_value,
            "contract_expiration_date_market": matched.contract_expiration_date,
        }
