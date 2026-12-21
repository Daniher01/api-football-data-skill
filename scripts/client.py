"""HTTP client for API-Football v3 with local disk cache, rate-limit tracking, and circuit breaker."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


BASE_URL = "https://v3.football.api-sports.io"
DEFAULT_CACHE_DIR = Path.home() / ".cache" / "api-football-data" / "api_football"


class ApiFootballError(Exception):
    """Base exception for API-Football client errors."""


class CircuitBreakerOpenError(ApiFootballError):
    """Raised when the circuit breaker is open or daily/minute quota is exhausted."""


class PlanRestrictionError(ApiFootballError):
    """Raised when the API-Football subscription plan restricts the requested resource/season."""


DEFAULT_API_KEY_ENV_VARS: tuple[str, ...] = ("API_FOOTBALL_API_KEY", "API_FOOTBALL_KEY")


def load_api_key(env_var: str | None = None, dotenv_path: Path | None = None) -> str | None:
    """Resolve the API-Football key from environment variables or a local .env file."""
    candidates = (env_var,) if env_var else DEFAULT_API_KEY_ENV_VARS
    for name in candidates:
        key = os.environ.get(name, "").strip()
        if key:
            return key

    env_file = dotenv_path if dotenv_path is not None else Path.cwd() / ".env"
    if not env_file.is_file():
        return None

    try:
        parsed: dict[str, str] = {}
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            cleaned = v.strip().strip('"').strip("'")
            if cleaned:
                parsed[k.strip()] = cleaned
        for name in candidates:
            if name in parsed:
                return parsed[name]
    except OSError:
        return None

    return None


@dataclass
class RateLimitState:
    """Tracks API-Football rate-limit headers and circuit breaker state."""

    remaining_min: int | None = None
    remaining_day: int | None = None
    consecutive_failures: int = 0
    circuit_open: bool = False
    circuit_reason: str = ""
    last_request_ts: float = 0.0
    requests_made: int = 0
    cache_hits: int = 0


@dataclass
class ApiFootballClient:
    """Zero-dependency API-Football v3 client with disk cache and circuit breaker."""

    api_key: str
    base_url: str = BASE_URL
    cache_dir: Path = field(default_factory=lambda: DEFAULT_CACHE_DIR)
    use_cache: bool = True
    wait_on_minute_limit: bool = True
    min_delay: float = 0.0
    min_remaining_day: int = 1
    max_retries: int = 2
    failure_threshold: int = 3
    timeout: int = 30
    state: RateLimitState = field(default_factory=RateLimitState)

    def __post_init__(self) -> None:
        self.cache_dir = Path(self.cache_dir)
        if self.use_cache:
            self.cache_dir.mkdir(parents=True, exist_ok=True)

    def _cache_path(self, endpoint: str, params: dict[str, Any] | None) -> Path:
        clean_ep = endpoint.strip("/").replace("/", "_")
        normalized = sorted(
            (str(k), str(v))
            for k, v in (params or {}).items()
            if v is not None
        )
        canonical = f"{clean_ep}?{urllib.parse.urlencode(normalized)}"
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
        safe_parts = "_".join(f"{k}-{v}" for k, v in normalized)
        if len(safe_parts) > 80:
            safe_parts = safe_parts[:80]
        filename = f"{clean_ep}_{safe_parts}_{digest}.json" if safe_parts else f"{clean_ep}_{digest}.json"
        filename = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in filename)
        return self.cache_dir / filename

    def _read_cache(self, path: Path) -> dict[str, Any] | None:
        if not self.use_cache or not path.is_file():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                self.state.cache_hits += 1
                return data
        except (OSError, json.JSONDecodeError):
            return None
        return None

    def _write_cache(self, path: Path, payload: dict[str, Any]) -> None:
        if not self.use_cache:
            return
        tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        try:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp_path, path)
        except OSError:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass

    @staticmethod
    def _parse_int_header(headers: Any, name: str) -> int | None:
        if headers is None:
            return None
        raw = headers.get(name)
        if raw is None:
            return None
        try:
            return int(str(raw).strip())
        except (ValueError, TypeError):
            return None

    def _update_rate_headers(self, headers: Any) -> None:
        rem_min = self._parse_int_header(headers, "x-ratelimit-remaining")
        rem_day = self._parse_int_header(headers, "x-ratelimit-requests-remaining")
        if rem_min is not None:
            self.state.remaining_min = rem_min
        if rem_day is not None:
            self.state.remaining_day = rem_day

    def _check_circuit_before_request(self) -> None:
        if self.state.circuit_open:
            raise CircuitBreakerOpenError(
                f"Circuit breaker is open: {self.state.circuit_reason or 'previous quota/server error'}."
            )

        if self.state.remaining_day is not None and self.state.remaining_day <= self.min_remaining_day:
            self.state.circuit_open = True
            self.state.circuit_reason = (
                f"Daily API-Football quota safety margin reached "
                f"(remaining_day={self.state.remaining_day} <= min_remaining_day={self.min_remaining_day})."
            )
            raise CircuitBreakerOpenError(self.state.circuit_reason)

        if self.state.remaining_min is not None and self.state.remaining_min <= 2:
            if self.wait_on_minute_limit:
                elapsed = time.monotonic() - self.state.last_request_ts if self.state.last_request_ts else 0.0
                wait_seconds = max(1.0, min(62.0, 62.0 - elapsed))
                print(
                    f"[rate-limit] Per-minute quota near limit (remaining_min={self.state.remaining_min}). "
                    f"Sleeping {wait_seconds:.1f}s for window reset...",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(wait_seconds)
                self.state.remaining_min = None
            else:
                self.state.circuit_open = True
                self.state.circuit_reason = (
                    f"Per-minute API-Football quota near limit (remaining_min={self.state.remaining_min}) "
                    f"and wait_on_minute_limit=False."
                )
                raise CircuitBreakerOpenError(self.state.circuit_reason)

    @staticmethod
    def _inspect_payload_errors(payload: dict[str, Any]) -> None:
        errors = payload.get("errors")
        if not errors:
            return

        if isinstance(errors, dict):
            error_items = {str(k).lower(): str(v) for k, v in errors.items()}
            if "plan" in error_items or any("plan" in msg.lower() for msg in error_items.values()):
                raise PlanRestrictionError("; ".join(f"{k}: {v}" for k, v in error_items.items()))
            if "requests" in error_items or "rateLimit" in errors or "ratelimit" in error_items:
                raise CircuitBreakerOpenError("; ".join(f"{k}: {v}" for k, v in error_items.items()))
            raise ApiFootballError("; ".join(f"{k}: {v}" for k, v in error_items.items()))

        if isinstance(errors, list):
            joined = "; ".join(str(e) for e in errors)
            if "plan" in joined.lower():
                raise PlanRestrictionError(joined)
            if "limit" in joined.lower() or "quota" in joined.lower():
                raise CircuitBreakerOpenError(joined)
            raise ApiFootballError(joined)

        text = str(errors)
        if "plan" in text.lower():
            raise PlanRestrictionError(text)
        raise ApiFootballError(text)

    def _open_circuit(self, reason: str) -> None:
        self.state.circuit_open = True
        self.state.circuit_reason = reason

    def _http_get(self, url: str) -> tuple[int, Any, bytes]:
        req = urllib.request.Request(
            url,
            headers={
                "x-apisports-key": self.api_key,
                "Accept": "application/json",
                "User-Agent": "api-football-data-skill/1.0",
            },
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return resp.status, resp.headers, resp.read()

    def get(self, endpoint: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Execute a GET request against API-Football v3 with cache, rate limiting, and circuit breaker."""
        cache_path = self._cache_path(endpoint, params)
        cached = self._read_cache(cache_path)
        if cached is not None:
            return cached

        clean_params = {k: v for k, v in (params or {}).items() if v is not None}
        query = urllib.parse.urlencode(sorted((str(k), str(v)) for k, v in clean_params.items()))
        ep = endpoint if endpoint.startswith("/") else f"/{endpoint}"
        url = f"{self.base_url.rstrip('/')}{ep}"
        if query:
            url = f"{url}?{query}"

        attempt = 0
        while True:
            self._check_circuit_before_request()
            if self.min_delay > 0 and self.state.last_request_ts > 0:
                elapsed = time.monotonic() - self.state.last_request_ts
                remaining_wait = self.min_delay - elapsed
                if remaining_wait > 0:
                    time.sleep(remaining_wait)
            try:
                self.state.last_request_ts = time.monotonic()
                _status, headers, raw_body = self._http_get(url)
                self.state.requests_made += 1
                self._update_rate_headers(headers)

                payload = json.loads(raw_body.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ApiFootballError(f"Unexpected JSON payload type: {type(payload).__name__}")

                # Inspect API-level errors BEFORE caching
                try:
                    self._inspect_payload_errors(payload)
                except PlanRestrictionError:
                    # Do NOT trip circuit breaker or cache plan restrictions
                    self.state.consecutive_failures = 0
                    raise
                except CircuitBreakerOpenError as exc:
                    self._open_circuit(str(exc))
                    raise

                self.state.consecutive_failures = 0
                self._write_cache(cache_path, payload)
                return payload

            except urllib.error.HTTPError as exc:
                self.state.requests_made += 1
                self._update_rate_headers(exc.headers)
                status = exc.code

                if status == 429:
                    self.state.consecutive_failures += 1
                    if attempt < self.max_retries:
                        attempt += 1
                        backoff = min(60.0, 2.0 ** attempt * 3.0)
                        print(
                            f"[rate-limit] HTTP 429 on {ep}. Retry {attempt}/{self.max_retries} in {backoff:.1f}s...",
                            file=sys.stderr,
                        )
                        time.sleep(backoff)
                        continue
                    self._open_circuit(f"HTTP 429 Too Many Requests persisted after {self.max_retries} retries.")
                    raise CircuitBreakerOpenError(self.state.circuit_reason) from exc

                if 500 <= status < 600:
                    self.state.consecutive_failures += 1
                    if self.state.consecutive_failures >= self.failure_threshold:
                        self._open_circuit(
                            f"Circuit breaker opened after {self.state.consecutive_failures} consecutive 5xx failures (last HTTP {status})."
                        )
                        raise CircuitBreakerOpenError(self.state.circuit_reason) from exc
                    if attempt < self.max_retries:
                        attempt += 1
                        backoff = 2.0 ** attempt
                        time.sleep(backoff)
                        continue
                    self._open_circuit(f"HTTP {status} server error persisted on {ep}.")
                    raise CircuitBreakerOpenError(self.state.circuit_reason) from exc

                raise ApiFootballError(f"HTTP {status} error on {ep}: {exc.reason}") from exc

            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                reason = getattr(exc, "reason", str(exc))
                self.state.consecutive_failures += 1
                if self.state.consecutive_failures >= self.failure_threshold:
                    self._open_circuit(f"Network error threshold reached: {reason}")
                    raise CircuitBreakerOpenError(self.state.circuit_reason) from exc
                if attempt < self.max_retries:
                    attempt += 1
                    time.sleep(2.0 ** attempt)
                    continue
                raise ApiFootballError(f"Network error on {ep}: {reason}") from exc

    # --- High-level API-Football v3 endpoint helpers ---

    def search_players(self, name: str, season: int | None = None, league: int | None = None) -> list[dict[str, Any]]:
        """Search players by name. Uses /players/profiles if no season/league is provided, else /players."""
        if season is None and league is None:
            payload = self.get("/players/profiles", {"search": name})
        else:
            params: dict[str, Any] = {"search": name}
            if season is not None:
                params["season"] = season
            if league is not None:
                params["league"] = league
            payload = self.get("/players", params)
        return payload.get("response", []) or []

    def get_player_seasons(self, player_id: int) -> list[int]:
        """Return available seasons for a given player ID."""
        payload = self.get("/players/seasons", {"player": player_id})
        seasons = payload.get("response", []) or []
        return sorted(int(s) for s in seasons if str(s).isdigit())

    def get_player_stats(self, player_id: int, season: int) -> list[dict[str, Any]]:
        """Fetch /players?id=<id>&season=<season>."""
        payload = self.get("/players", {"id": player_id, "season": season})
        return payload.get("response", []) or []

    def get_player_injuries(self, player_id: int, season: int) -> list[dict[str, Any]]:
        """Fetch /injuries?player=<id>&season=<season>."""
        payload = self.get("/injuries", {"player": player_id, "season": season})
        return payload.get("response", []) or []

    def get_team_statistics_raw(self, team_id: int, league_id: int, season: int) -> dict[str, Any]:
        """Fetch raw /teams/statistics?team=<team_id>&league=<league_id>&season=<season> payload."""
        return self.get(
            "/teams/statistics",
            {"team": team_id, "league": league_id, "season": season},
        )

    def get_team_statistics(self, team_id: int, league_id: int, season: int) -> dict[str, Any]:
        """Fetch /teams/statistics?team=<team_id>&league=<league_id>&season=<season>."""
        payload = self.get_team_statistics_raw(team_id=team_id, league_id=league_id, season=season)
        resp = payload.get("response")
        return resp if isinstance(resp, dict) else {}

    def get_league_players_page(self, league_id: int, season: int, page: int = 1) -> dict[str, Any]:
        """Fetch raw /players?league=<league_id>&season=<season>&page=<page> payload."""
        return self.get(
            "/players",
            {"league": league_id, "season": season, "page": page},
        )

    def get_league_injuries(self, league_id: int, season: int) -> dict[str, Any]:
        """Fetch raw /injuries?league=<league_id>&season=<season> payload."""
        return self.get(
            "/injuries",
            {"league": league_id, "season": season},
        )

    def get_standings(self, league_id: int, season: int) -> dict[str, Any]:
        """Fetch raw /standings?league=<league_id>&season=<season> payload."""
        return self.get(
            "/standings",
            {"league": int(league_id), "season": int(season)},
        )

    def get_league_fixtures(self, league_id: int, season: int) -> dict[str, Any]:
        """Fetch raw /fixtures?league=<league_id>&season=<season> payload."""
        return self.get(
            "/fixtures",
            {"league": league_id, "season": season},
        )

    def get_fixtures_by_ids(self, fixture_ids: list[int] | tuple[int, ...]) -> dict[str, Any]:
        """Fetch raw /fixtures?ids=<id1>-<id2>-... payload (max 20 IDs per API-Football)."""
        if not fixture_ids:
            raise ValueError("fixture_ids must be non-empty.")
        if len(fixture_ids) > 20:
            raise ValueError(f"API-Football /fixtures?ids= supports at most 20 IDs, got {len(fixture_ids)}.")
        ids_param = "-".join(str(int(fid)) for fid in fixture_ids)
        return self.get("/fixtures", {"ids": ids_param})

    def get_team_coaches(self, team_id: int) -> dict[str, Any]:
        """Fetch raw /coachs?team=<team_id> payload."""
        return self.get("/coachs", {"team": int(team_id)})

    def get_coach_by_id(self, coach_id: int) -> dict[str, Any]:
        """Fetch raw /coachs?id=<coach_id> payload."""
        return self.get("/coachs", {"id": int(coach_id)})

    def get_team_transfers(self, team_id: int) -> dict[str, Any]:
        """Fetch raw /transfers?team=<team_id> payload."""
        return self.get("/transfers", {"team": int(team_id)})

    def get_league_teams(self, league_id: int, season: int) -> dict[str, Any]:
        """Fetch raw /teams?league=<league_id>&season=<season> payload."""
        return self.get("/teams", {"league": int(league_id), "season": int(season)})

    def get_team_squad(self, team_id: int) -> dict[str, Any]:
        """Fetch raw /players/squads?team=<team_id> payload (current squad)."""
        return self.get("/players/squads", {"team": int(team_id)})

    def get_coach_trophies(self, coach_id: int) -> dict[str, Any]:
        """Fetch raw /trophies?coach=<coach_id> payload (full career trophies)."""
        return self.get("/trophies", {"coach": int(coach_id)})
