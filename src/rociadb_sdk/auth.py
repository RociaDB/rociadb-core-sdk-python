"""OAuth2 client-credentials authentication: the standalone token fetch, and the
`TokenManager` that caches a token and keeps it fresh.

`RociaDbBuilder.build` sets all of this up on its own; reach for this module only to
drive tokens yourself.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Optional, Tuple

from rociadb_sdk.errors import RociaDbAuthError
from rociadb_sdk.retry import _full_jitter

_logger = logging.getLogger("rociadb_sdk")

#: Deadline on each token request, in seconds. An IdP that accepts the connection and
#: never answers would otherwise hang `build()`, and every later refresh, forever.
DEFAULT_TOKEN_REQUEST_TIMEOUT = 30.0

_ASSUMED_EXPIRES_IN = 300
_DEFAULT_TOKEN_TYPE = "Bearer"
_MIN_REFRESH_INTERVAL = 5.0
_REFRESH_RETRY_BASE_DELAY = 1.0
_REFRESH_RETRY_MAX_DELAY = 30.0


@dataclass(frozen=True)
class TokenResponse:
    """A successful OAuth2 client-credentials token response.

    `expires_in` is whole seconds; a fractional value or a numeric string is accepted
    and truncated, and 300 is assumed (with a warning) when the IdP omits it.
    `token_type` is ``"Bearer"`` when omitted; its case is preserved.
    """

    access_token: str
    expires_in: int
    token_type: str

    def __repr__(self) -> str:
        return (
            f"TokenResponse(access_token='<redacted>', expires_in={self.expires_in}, "
            f"token_type={self.token_type!r})"
        )


def _parse_token_response(raw: Any) -> TokenResponse:
    def invalid(detail: str) -> RociaDbAuthError:
        return RociaDbAuthError(f"failed to parse token response: {detail}")

    if not isinstance(raw, dict):
        raise invalid("not a JSON object")
    access_token = raw.get("access_token")
    if not isinstance(access_token, str) or not access_token:
        raise invalid("missing access_token")
    expires_in_raw = raw.get("expires_in")
    if expires_in_raw is None:
        _logger.warning(
            "the token response omitted expires_in; assuming a short lifetime and "
            "refreshing on that cadence assumed_expires_in_secs=%d",
            _ASSUMED_EXPIRES_IN,
        )
        expires_in = _ASSUMED_EXPIRES_IN
    else:
        parsed = _expires_in_seconds(expires_in_raw)
        if parsed is None:
            raise invalid("expires_in must be a non-negative number of seconds")
        expires_in = parsed
    token_type = raw.get("token_type")
    if token_type is None:
        token_type = _DEFAULT_TOKEN_TYPE
    elif not isinstance(token_type, str):
        raise invalid("token_type must be a string")
    return TokenResponse(access_token=access_token, expires_in=expires_in, token_type=token_type)


def _expires_in_seconds(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    elif isinstance(value, str) and value.strip():
        try:
            number = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    if number != number or number in (float("inf"), float("-inf")) or number < 0:
        return None
    return int(number)


def _fetch_token_sync(
    token_url: str, client_id: str, client_secret: str, timeout: float
) -> TokenResponse:
    body = urllib.parse.urlencode(
        {"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret}
    ).encode("ascii")
    request = urllib.request.Request(
        token_url,
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = response.read()
    except urllib.error.HTTPError as exc:
        raise RociaDbAuthError(f"token endpoint returned error: HTTP {exc.code}") from None
    except (urllib.error.URLError, OSError, ValueError) as exc:
        reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
        raise RociaDbAuthError(f"token request failed: {reason}") from None
    try:
        raw = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise RociaDbAuthError("failed to parse token response: not valid JSON") from None
    return _parse_token_response(raw)


async def fetch_token(
    token_url: str,
    client_id: str,
    client_secret: str,
    *,
    timeout: float = DEFAULT_TOKEN_REQUEST_TIMEOUT,
) -> TokenResponse:
    """Fetch one OAuth2 client-credentials token, outside of any `TokenManager`.

    A non-``https`` token URL is allowed (for a local IdP) but logged as a warning,
    since the credentials and the token then travel in cleartext. Every failure is a
    `RociaDbAuthError`, whose message never names the token URL. The blocking HTTP
    request runs in a worker thread so the event loop is never blocked.
    """
    if not token_url.lower().startswith("https://"):
        _logger.warning(
            "fetching an OAuth2 token over a non-https token_url; client credentials and "
            "the access token will be sent in cleartext"
        )
    return await asyncio.to_thread(_fetch_token_sync, token_url, client_id, client_secret, timeout)


def _observe(future: asyncio.Future[None]) -> None:
    if not future.cancelled():
        future.exception()


class TokenRefreshGuard:
    """Stops a background refresh started with `TokenManager.spawn_refresh`.
    `RociaDbClient.close` stops the client's."""

    def __init__(self, task: asyncio.Task[None]) -> None:
        self._task = task

    def stop(self) -> None:
        """Cancel the background refresh. Idempotent."""
        self._task.cancel()

    async def aclose(self) -> None:
        """Cancel the background refresh and wait for it to stop."""
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task


class TokenManager:
    """Fetches, caches and refreshes OAuth2 client-credentials bearer tokens.

    `refresh_now` coalesces concurrent callers into one fetch: a caller arriving while
    a refresh is in flight shares that refresh's outcome, its failure included, and one
    arriving after it settled makes its own - so a failing IdP never wedges the
    manager. The cached token is only ever replaced by a successful refresh. Neither
    the token nor the credentials appear in its ``repr``.
    """

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        token: TokenResponse,
        *,
        timeout: float = DEFAULT_TOKEN_REQUEST_TIMEOUT,
    ) -> None:
        """Wrap an already-fetched `token`. Prefer `TokenManager.create`."""
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._timeout = timeout
        self._install(token)
        self._inflight: Optional[asyncio.Future[None]] = None
        self._wake = asyncio.Event()

    def __repr__(self) -> str:
        return "TokenManager(<redacted>)"

    @classmethod
    async def create(
        cls,
        token_url: str,
        client_id: str,
        client_secret: str,
        *,
        timeout: float = DEFAULT_TOKEN_REQUEST_TIMEOUT,
    ) -> TokenManager:
        """Fetch the first token and return a manager holding it."""
        token = await fetch_token(token_url, client_id, client_secret, timeout=timeout)
        return cls(token_url, client_id, client_secret, token, timeout=timeout)

    def _install(self, token: TokenResponse) -> None:
        self._authorization = f"{token.token_type} {token.access_token}"
        self._expires_in = token.expires_in
        self._fetched_at = time.monotonic()

    def refresh_interval(self) -> float:
        """How often the background refresh should run, in seconds: two thirds of the
        token's lifetime, floored at five seconds and kept below the lifetime."""
        with_margin = float(self._expires_in * 2 // 3)
        floored = max(with_margin, _MIN_REFRESH_INTERVAL)
        ceiling = float(max(self._expires_in - 1, 1))
        return min(floored, ceiling)

    def metadata(self) -> Tuple[Tuple[str, str], ...]:
        """Outgoing gRPC metadata carrying the cached ``authorization`` header."""
        return (("authorization", self._authorization),)

    async def ensure_fresh(self, margin: float) -> None:
        """Refresh only when less than `margin` seconds of the token's advertised
        lifetime is left, and return immediately otherwise (still coalesced)."""
        remaining = self._expires_in - (time.monotonic() - self._fetched_at)
        if remaining >= margin:
            return
        await self.refresh_now()

    async def refresh_now(self) -> None:
        """Fetch a new token now, coalesced with any refresh already in flight."""
        if self._inflight is None or self._inflight.done():
            self._inflight = asyncio.ensure_future(self._fetch_and_install())
            # Retrieve the outcome even if every waiter was cancelled, so asyncio never
            # reports an unobserved exception.
            self._inflight.add_done_callback(_observe)
        await asyncio.shield(self._inflight)

    async def _fetch_and_install(self) -> None:
        token = await fetch_token(
            self._token_url, self._client_id, self._client_secret, timeout=self._timeout
        )
        self._install(token)

    def request_refresh(self) -> None:
        """Wake the background refresh (see `spawn_refresh`) without waiting for the
        round trip. A no-op effect when none is running."""
        self._wake.set()

    def spawn_refresh(self, interval: float) -> TokenRefreshGuard:
        """Refresh in the background: first after `interval` seconds (floored at one),
        then every `refresh_interval` after each success. A failed refresh is logged as
        a warning and retried with exponential, jittered backoff (roughly 1 s, 2 s, 4 s,
        8 s, 16 s, then 30 s) until one succeeds. `request_refresh` wakes it."""
        return TokenRefreshGuard(asyncio.ensure_future(self._refresh_loop(max(interval, 1.0))))

    async def _refresh_loop(self, first_delay: float) -> None:
        delay = first_delay
        failures = 0
        while True:
            requested = False
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=delay)
                requested = True
            except TimeoutError:
                pass
            self._wake.clear()
            try:
                await self.refresh_now()
            except RociaDbAuthError as error:
                ceiling = min(
                    _REFRESH_RETRY_BASE_DELAY * 2 ** min(failures, 30), _REFRESH_RETRY_MAX_DELAY
                )
                delay = ceiling / 2 + _full_jitter(ceiling / 2)
                failures += 1
                _logger.warning(
                    "token refresh failed; retrying with backoff error=%r requested=%s "
                    "consecutive_failures=%d retry_in_ms=%d",
                    str(error),
                    requested,
                    failures,
                    round(delay * 1000),
                )
            else:
                failures = 0
                delay = self.refresh_interval()
