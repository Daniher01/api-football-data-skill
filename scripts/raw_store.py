"""Permanent hierarchical Bronze Raw Data Lake storage for API-Football v3 payloads."""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any


DEFAULT_RAW_DIR = Path("data_lake") / "raw"


def slugify(text: str | None, fallback: str = "unknown") -> str:
    """Create a filesystem-safe lowercase ASCII slug."""
    decomposed = unicodedata.normalize("NFKD", text or "")
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    slug = re.sub(r"[^a-zA-Z0-9]+", "-", ascii_only.lower()).strip("-")
    return slug or fallback


@dataclass
class RawDataLakeStore:
    """Read-first, never-delete Bronze Data Lake partitioned by season, league, club, and player.

    Layout::

        <raw_dir>/
        └── season=<season>/
            ├── _no_records/
            │   └── <player_id>_stats.json
            └── league=<league_id>_<league_slug>/
                └── club=<team_id>_<club_slug>/
                    ├── team_statistics.json
                    └── players/
                        └── <player_id>_<player_slug>/
                            ├── stats.json
                            └── injuries.json
    """

    raw_dir: Path = DEFAULT_RAW_DIR

    def __post_init__(self) -> None:
        self.raw_dir = Path(self.raw_dir)

    def _season_dir(self, season: int) -> Path:
        return self.raw_dir / f"season={season}"

    def _club_dir(
        self,
        season: int,
        league_id: int,
        league_name: str | None,
        team_id: int,
        team_name: str | None,
    ) -> Path:
        league_slug = slugify(league_name, fallback="league")
        club_slug = slugify(team_name, fallback="club")
        return (
            self._season_dir(season)
            / f"league={league_id}_{league_slug}"
            / f"club={team_id}_{club_slug}"
        )

    def _player_dir(
        self,
        season: int,
        league_id: int,
        league_name: str | None,
        team_id: int,
        team_name: str | None,
        player_id: int,
        player_name: str | None,
    ) -> Path:
        player_slug = slugify(player_name, fallback="player")
        return (
            self._club_dir(season, league_id, league_name, team_id, team_name)
            / "players"
            / f"{player_id}_{player_slug}"
        )

    @staticmethod
    def _read_json_dict(path: Path) -> dict[str, Any] | None:
        if not path.is_file():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        return data if isinstance(data, dict) else None

    @staticmethod
    def _write_json(path: Path, payload: dict[str, Any]) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        return path

    def _find_player_stats_path(self, player_id: int, season: int) -> Path | None:
        season_dir = self._season_dir(season)
        if not season_dir.is_dir():
            return None

        matches = sorted(season_dir.glob(f"**/players/{player_id}_*/stats.json"))
        if matches:
            return matches[0]

        no_records = season_dir / "_no_records" / f"{player_id}_stats.json"
        if no_records.is_file():
            return no_records
        return None

    def find_player_stats(self, player_id: int, season: int) -> dict[str, Any] | None:
        """Return cached /players JSON for (player_id, season), or None if not stored."""
        path = self._find_player_stats_path(player_id, season)
        if path is None:
            return None
        return self._read_json_dict(path)

    def save_player_stats(
        self,
        player_id: int,
        player_name: str | None,
        season: int,
        league_id: int | None,
        league_name: str | None,
        team_id: int | None,
        team_name: str | None,
        payload: dict[str, Any] | list[dict[str, Any]],
    ) -> Path:
        """Persist raw /players payload into the hierarchical lake (never deletes existing files)."""
        if isinstance(payload, dict):
            normalized_payload = payload
            response = payload.get("response")
        else:
            response = payload
            normalized_payload = {
                "endpoint": "/players",
                "player_id": player_id,
                "season": season,
                "response": response,
            }

        is_empty = not response
        if is_empty or league_id is None or team_id is None:
            target = self._season_dir(season) / "_no_records" / f"{player_id}_stats.json"
            return self._write_json(target, normalized_payload)

        target = (
            self._player_dir(
                season=season,
                league_id=league_id,
                league_name=league_name,
                team_id=team_id,
                team_name=team_name,
                player_id=player_id,
                player_name=player_name,
            )
            / "stats.json"
        )
        return self._write_json(target, normalized_payload)

    def find_player_injuries(self, player_id: int, season: int) -> dict[str, Any] | None:
        """Return cached /injuries JSON for (player_id, season), or None if not stored."""
        season_dir = self._season_dir(season)
        if not season_dir.is_dir():
            return None

        matches = sorted(season_dir.glob(f"**/players/{player_id}_*/injuries.json"))
        if matches:
            return self._read_json_dict(matches[0])

        no_records = season_dir / "_no_records" / f"{player_id}_injuries.json"
        if no_records.is_file():
            return self._read_json_dict(no_records)
        return None

    def save_player_injuries(
        self,
        player_id: int,
        player_name: str | None,
        season: int,
        league_id: int | None,
        league_name: str | None,
        team_id: int | None,
        team_name: str | None,
        payload: dict[str, Any] | list[dict[str, Any]],
    ) -> Path:
        """Persist raw /injuries payload beside stats.json in the player's folder."""
        if isinstance(payload, dict):
            normalized_payload = payload
        else:
            normalized_payload = {
                "endpoint": "/injuries",
                "player_id": player_id,
                "season": season,
                "response": payload,
            }

        if league_id is not None and team_id is not None:
            target = (
                self._player_dir(
                    season=season,
                    league_id=league_id,
                    league_name=league_name,
                    team_id=team_id,
                    team_name=team_name,
                    player_id=player_id,
                    player_name=player_name,
                )
                / "injuries.json"
            )
            return self._write_json(target, normalized_payload)

        stats_path = self._find_player_stats_path(player_id, season)
        if stats_path is not None and stats_path.name == "stats.json":
            return self._write_json(stats_path.parent / "injuries.json", normalized_payload)

        target = self._season_dir(season) / "_no_records" / f"{player_id}_injuries.json"
        return self._write_json(target, normalized_payload)

    def find_team_statistics(self, season: int, league_id: int, team_id: int) -> dict[str, Any] | None:
        """Return cached /teams/statistics JSON for (season, league_id, team_id), or None."""
        season_dir = self._season_dir(season)
        if not season_dir.is_dir():
            return None

        matches = sorted(
            season_dir.glob(f"league={league_id}_*/club={team_id}_*/team_statistics.json")
        )
        if matches:
            return self._read_json_dict(matches[0])
        return None

    def save_team_statistics(
        self,
        season: int,
        league_id: int,
        league_name: str | None,
        team_id: int,
        team_name: str | None,
        payload: dict[str, Any],
    ) -> Path:
        """Persist raw /teams/statistics payload shared by all teammates on the same club."""
        target = (
            self._club_dir(
                season=season,
                league_id=league_id,
                league_name=league_name,
                team_id=team_id,
                team_name=team_name,
            )
            / "team_statistics.json"
        )
        return self._write_json(target, payload)

    def list_cached_seasons(self, player_id: int) -> list[int]:
        """Discover all locally cached season start years for a given player ID."""
        if not self.raw_dir.is_dir():
            return []

        seasons: set[int] = set()
        for season_dir in self.raw_dir.glob("season=*"):
            if not season_dir.is_dir():
                continue
            suffix = season_dir.name.removeprefix("season=")
            if not suffix.isdigit():
                continue
            season = int(suffix)
            has_stats = bool(list(season_dir.glob(f"**/players/{player_id}_*/stats.json")))
            has_marker = (season_dir / "_no_records" / f"{player_id}_stats.json").is_file()
            if has_stats or has_marker:
                seasons.add(season)
        return sorted(seasons)

    def find_player_id_by_name(self, player_name: str) -> int | None:
        """Attempt to resolve a player ID from locally cached player folders by slug."""
        if not self.raw_dir.is_dir():
            return None
        target_slug = slugify(player_name, fallback="")
        if not target_slug:
            return None
        for stats_path in sorted(self.raw_dir.glob(f"season=*/**/players/*_{target_slug}/stats.json")):
            folder_name = stats_path.parent.name
            prefix = folder_name.split("_", 1)[0]
            if prefix.isdigit():
                return int(prefix)
        return None
