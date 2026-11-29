"""`RociaDbBuilder` and `RociaDbClient`."""

from __future__ import annotations

import asyncio
import logging
import os
import urllib.parse
from typing import Any, Awaitable, Callable, List, Optional, Tuple, TypeVar

import grpc
import grpc.aio

from rociadb_sdk._pb.upstream.v1 import upstream_pb2_grpc as rpc
from rociadb_sdk.auth import DEFAULT_TOKEN_REQUEST_TIMEOUT, TokenManager, TokenRefreshGuard
from rociadb_sdk.document import _DocumentMixin
from rociadb_sdk.errors import RociaDbConfigError, RociaDbConnectionError
from rociadb_sdk.file import DEFAULT_MAX_FILE_BYTES, _FileMixin
from rociadb_sdk.graph import _GraphMixin
from rociadb_sdk.retry import _retry
from rociadb_sdk.tenant import _TenantMixin
from rociadb_sdk.types import RetryPolicy

_logger = logging.getLogger("rociadb_sdk")
_R = TypeVar("_R")

DEFAULT_HOST = "http://127.0.0.1:50051"

#: Connect timeout, in seconds, applied when `RociaDbBuilder.connect_timeout` is never
#: called.
DEFAULT_CONNECT_TIMEOUT = 10.0


def _resolve_endpoint(host: str) -> Tuple[str, bool]:
    """Validate `host` - a scheme (``http`` or ``https``), a hostname and an optional
    port, nothing else - into a gRPC target and a TLS flag."""
    if "#" in host:
        raise RociaDbConfigError(
            f"RociaDB host must contain only a hostname and port, got a fragment in {host!r}"
        )
    try:
        parsed = urllib.parse.urlsplit(host if "://" in host else f"http://{host}")
        port = parsed.port
    except ValueError as exc:
        raise RociaDbConfigError(f"invalid upstream host: {exc}") from exc
    if parsed.scheme not in ("http", "https"):
        raise RociaDbConfigError(f"RociaDB host must use http:// or https://, got {host!r}")
    if not parsed.hostname or parsed.username or parsed.password:
        raise RociaDbConfigError(
            f"RociaDB host must contain only a hostname and port, got {host!r}"
        )
    if parsed.path not in ("", "/"):
        raise RociaDbConfigError(
            f"RociaDB host must contain only a hostname and port, got path {parsed.path!r}"
        )
    if parsed.query or "?" in host:
        raise RociaDbConfigError(
            f"RociaDB host must contain only a hostname and port, got query {parsed.query!r}"
        )
    tls = parsed.scheme == "https"
    hostname = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
    return f"{hostname}:{port if port is not None else (443 if tls else 80)}", tls


def _positive(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not value > 0:
        raise RociaDbConfigError(f"{name} must be greater than zero")
    return float(value)


class RociaDbBuilder:
    """Builder for `RociaDbClient`.

    Every setter stores its value and returns the builder, so a configuration is one
    chain; nothing is validated until `build`, which can be called more than once.
    Durations are in seconds.
    """

    def __init__(self) -> None:
        self._host: Optional[str] = DEFAULT_HOST
        self._auth_enabled = True
        self._token_url: Optional[str] = None
        self._client_id: Optional[str] = None
        self._client_secret: Optional[str] = None
        self._connect_timeout: Optional[float] = None
        self._request_timeout: Optional[float] = None
        self._tls_config: Optional[grpc.ChannelCredentials] = None
        self._http2_keep_alive: Optional[Tuple[float, float]] = None
        self._max_decoding_message_size: Optional[int] = None
        self._max_file_bytes: Optional[int] = None

    def __repr__(self) -> str:
        def presence(value: Optional[str]) -> str:
            return "<set>" if value else "<unset>"

        return (
            f"RociaDbBuilder(host={self._host!r}, auth_enabled={self._auth_enabled}, "
            f"token_url={presence(self._token_url)}, client_id={presence(self._client_id)}, "
            f"client_secret={presence(self._client_secret)})"
        )

    def host(self, host: str) -> RociaDbBuilder:
        """Set the upstream host, for example ``http://127.0.0.1:50051`` (the default).
        Only a scheme, host and port are accepted; ``https://`` selects TLS."""
        self._host = host
        return self

    def auth_client_credentials(
        self, token_url: str, client_id: str, client_secret: str
    ) -> RociaDbBuilder:
        """Configure OAuth2 client credentials, overriding the ``AUTH_TOKEN_URL``,
        ``AUTH_CLIENT_ID`` and ``AUTH_CLIENT_SECRET`` environment variables."""
        self._auth_enabled = True
        self._token_url, self._client_id, self._client_secret = token_url, client_id, client_secret
        return self

    def disable_auth(self) -> RociaDbBuilder:
        """Send no ``authorization`` metadata. For a controlled local or test deployment
        only: `build` logs a warning when it takes effect."""
        self._auth_enabled = False
        return self

    def connect_timeout(self, timeout: float) -> RociaDbBuilder:
        """Deadline for connecting, in seconds. Defaults to 10; a non-positive value is
        rejected by `build`."""
        self._connect_timeout = timeout
        return self

    def request_timeout(self, timeout: float) -> RociaDbBuilder:
        """Deadline for every unary RPC, in seconds. Opt-in, no default. An expired
        deadline raises `RociaDbStatusError` with ``code == DEADLINE_EXCEEDED``, and the
        server is told so it can abandon the work. **Per attempt** (the retry after
        ``UNAUTHENTICATED`` gets a fresh one); file transfers are deliberately not
        covered."""
        self._request_timeout = timeout
        return self

    def tls_config(self, credentials: grpc.ChannelCredentials) -> RociaDbBuilder:
        """Replace the TLS credentials used for an ``https://`` host (default:
        `grpc.ssl_channel_credentials()` with the system roots) - for a private CA or
        mTLS. TLS only applies to an ``https://`` host. No effect on
        `build_with_channel`."""
        self._tls_config = credentials
        return self

    def http2_keep_alive(self, interval: float, timeout: float) -> RociaDbBuilder:
        """Send HTTP/2 keep-alive pings every `interval` seconds, closing the connection
        when one goes `timeout` seconds unanswered, including while idle. Off by
        default. No effect on `build_with_channel`."""
        self._http2_keep_alive = (interval, timeout)
        return self

    def max_decoding_message_size(self, size: int) -> RociaDbBuilder:
        """Largest single message the client will decode, in bytes. Left unset, grpc's
        default of 4 MiB applies. A memory bound: raise it to what your data needs.
        grpc reads it from the channel, so `build_with_channel` refuses it with
        `RociaDbConfigError`: set ``grpc.max_receive_message_length`` on yours."""
        self._max_decoding_message_size = size
        return self

    def max_file_bytes(self, size: int) -> RociaDbBuilder:
        """Largest file `upload_file` and `upload_file_chunked` will send. Defaults to
        5 GiB, mirroring the server's default ``limits.max_file_bytes`` - only
        mirroring it, since the server always has the final say. Zero is rejected by
        `build`; `upload_file_stream` validates nothing."""
        self._max_file_bytes = size
        return self

    async def build(self) -> RociaDbClient:
        """Connect, fetch the first token, and return the client.

        With auth enabled, a background task then keeps the token fresh, every unary
        RPC refreshes and retries once on ``UNAUTHENTICATED``, and every streaming call
        refreshes first when its token is nearly expired. Raises `RociaDbConfigError`
        for a configuration mistake (before any socket is opened),
        `RociaDbConnectionError` when the dial fails, `RociaDbAuthError` when the IdP
        does.
        """
        if not self._host:
            raise RociaDbConfigError("missing upstream host")
        target, tls = _resolve_endpoint(self._host)
        connect_timeout = _positive(
            DEFAULT_CONNECT_TIMEOUT if self._connect_timeout is None else self._connect_timeout,
            "connect timeout",
        )
        request_timeout, max_file_bytes, credentials = self._resolve_settings()
        options: List[Tuple[str, Any]] = []
        if self._http2_keep_alive is not None:
            interval, timeout = self._http2_keep_alive
            options += [
                ("grpc.keepalive_time_ms", int(_positive(interval, "keep-alive interval") * 1000)),
                ("grpc.keepalive_timeout_ms", int(_positive(timeout, "keep-alive timeout") * 1000)),
                ("grpc.keepalive_permit_without_calls", 1),
            ]
        if self._max_decoding_message_size is not None:
            size = self._max_decoding_message_size
            if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
                raise RociaDbConfigError("max decoding message size must be a positive integer")
            options.append(("grpc.max_receive_message_length", size))
        _logger.debug(
            "building rocia db client host=%r auth_enabled=%s", self._host, self._auth_enabled
        )
        channel = (
            grpc.aio.secure_channel(
                target, self._tls_config or grpc.ssl_channel_credentials(), options=options
            )
            if tls
            else grpc.aio.insecure_channel(target, options=options)
        )
        try:
            await asyncio.wait_for(channel.channel_ready(), timeout=connect_timeout)
        except (TimeoutError, grpc.aio.AioRpcError, OSError) as exc:
            await channel.close()
            raise RociaDbConnectionError(
                f"failed to connect to upstream: {exc or 'connect timeout expired'}"
            ) from exc
        try:
            return await self._finish(
                channel, True, self._host, request_timeout, max_file_bytes, credentials
            )
        except BaseException:
            await channel.close()
            raise

    async def build_with_channel(self, channel: grpc.aio.Channel) -> RociaDbClient:
        """Build a client on a channel you created (a custom target, a Unix socket, an
        in-process test server), skipping host validation and dialing. Authentication is
        set up exactly as in `build`; `request_timeout` and `max_file_bytes` still
        apply. The TLS and keep-alive settings belong to the channel, and a
        `max_decoding_message_size` is refused. `RociaDbClient.close` leaves the
        channel open."""
        if self._max_decoding_message_size is not None:
            raise RociaDbConfigError(
                "max_decoding_message_size cannot apply to a caller-supplied channel: grpc "
                "reads the limit from the channel, so create it with the "
                '"grpc.max_receive_message_length" option instead'
            )
        host = self._host or "<caller-supplied channel>"
        _logger.debug(
            "building rocia db client on a caller-supplied channel host=%r auth_enabled=%s",
            host,
            self._auth_enabled,
        )
        request_timeout, max_file_bytes, credentials = self._resolve_settings()
        return await self._finish(
            channel, False, host, request_timeout, max_file_bytes, credentials
        )

    def _resolve_settings(self) -> Tuple[Optional[float], int, Optional[Tuple[str, str, str]]]:
        request_timeout = (
            None
            if self._request_timeout is None
            else _positive(self._request_timeout, "request timeout")
        )
        max_file_bytes = (
            DEFAULT_MAX_FILE_BYTES if self._max_file_bytes is None else self._max_file_bytes
        )
        if (
            isinstance(max_file_bytes, bool)
            or not isinstance(max_file_bytes, int)
            or max_file_bytes <= 0
        ):
            raise RociaDbConfigError("max file bytes must be greater than zero")
        credentials: Optional[Tuple[str, str, str]] = None
        if self._auth_enabled:
            token_url = self._token_url or os.environ.get("AUTH_TOKEN_URL")
            if not token_url:
                raise RociaDbConfigError("missing auth token url (set AUTH_TOKEN_URL)")
            client_id = self._client_id or os.environ.get("AUTH_CLIENT_ID")
            if not client_id:
                raise RociaDbConfigError("missing auth client id (set AUTH_CLIENT_ID)")
            client_secret = self._client_secret or os.environ.get("AUTH_CLIENT_SECRET")
            if not client_secret:
                raise RociaDbConfigError("missing auth client secret (set AUTH_CLIENT_SECRET)")
            credentials = (token_url, client_id, client_secret)
        return request_timeout, max_file_bytes, credentials

    async def _finish(
        self,
        channel: grpc.aio.Channel,
        owns_channel: bool,
        host: str,
        request_timeout: Optional[float],
        max_file_bytes: int,
        credentials: Optional[Tuple[str, str, str]],
    ) -> RociaDbClient:
        token_manager: Optional[TokenManager] = None
        guard: Optional[TokenRefreshGuard] = None
        if credentials is not None:
            _logger.debug("initializing upstream token manager host=%r", host)
            token_manager = await TokenManager.create(
                *credentials, timeout=DEFAULT_TOKEN_REQUEST_TIMEOUT
            )
            interval = token_manager.refresh_interval()
            _logger.debug(
                "starting background token refresh host=%r refresh_interval_secs=%s", host, interval
            )
            guard = token_manager.spawn_refresh(interval)
        else:
            _logger.warning("building rocia db client with auth disabled host=%r", host)
        return RociaDbClient._create(
            channel, owns_channel, host, request_timeout, max_file_bytes, token_manager, guard
        )


class RociaDbClient(_DocumentMixin, _GraphMixin, _FileMixin, _TenantMixin):
    """Async client for the RociaDB document, graph, file and tenant services.

    Build one with `RociaDbBuilder`, share it - every method is safe to call
    concurrently from many tasks - and `close` it on shutdown (or use it as an
    ``async with`` context manager). Its ``repr`` shows the host and whether auth is
    enabled, never a credential.
    """

    def __init__(self) -> None:
        raise TypeError("build a RociaDbClient with RociaDbBuilder")

    @classmethod
    def _create(
        cls,
        channel: grpc.aio.Channel,
        owns_channel: bool,
        host: str,
        request_timeout: Optional[float],
        max_file_bytes: int,
        token_manager: Optional[TokenManager],
        refresh_guard: Optional[TokenRefreshGuard],
    ) -> RociaDbClient:
        client = cls.__new__(cls)
        client._channel = channel
        client._owns_channel = owns_channel
        client._host = host
        client._request_timeout = request_timeout
        client._max_file_bytes = max_file_bytes
        client._token_manager = token_manager
        client._refresh_guard = refresh_guard
        client._closed = False
        # protoc emits the Stub classes without a companion .pyi.
        client._documents = rpc.DocumentServiceStub(channel)  # type: ignore[no-untyped-call]
        client._graph = rpc.GraphServiceStub(channel)  # type: ignore[no-untyped-call]
        client._files = rpc.FileServiceStub(channel)  # type: ignore[no-untyped-call]
        client._tenants = rpc.TenantServiceStub(channel)  # type: ignore[no-untyped-call]
        return client

    _owns_channel: bool
    _refresh_guard: Optional[TokenRefreshGuard]
    _closed: bool

    def __repr__(self) -> str:
        return f"RociaDbClient(host={self._host!r}, auth_enabled={self._token_manager is not None})"

    async def close(self) -> None:
        """Stop the background token refresh and close the channel the client created
        (a channel given to `build_with_channel` is left open). Idempotent; the client
        must not be used afterwards."""
        if self._closed:
            return
        self._closed = True
        if self._refresh_guard is not None:
            await self._refresh_guard.aclose()
        if self._owns_channel:
            await self._channel.close()

    async def __aenter__(self) -> RociaDbClient:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def refresh_auth_token(self) -> None:
        """Refresh the auth token now and wait for it.

        Rarely needed: every unary RPC already refreshes and retries once on
        ``UNAUTHENTICATED``, `upload_file` and the call opening a download do too,
        every streaming call refreshes first when its token is nearly expired, and a
        background task refreshes before expiry. What is left is out-of-band: a revoked
        token, a credential rotation, or an `upload_file_chunked` / `upload_file_stream`
        that failed with ``UNAUTHENTICATED``. A no-op when auth is disabled.
        """
        if self._token_manager is not None:
            await self._token_manager.refresh_now()

    def invalidate_auth_token(self) -> None:
        """Mark the cached token stale without waiting: wake the background refresh.
        Returns immediately; a no-op when auth is disabled."""
        if self._token_manager is not None:
            self._token_manager.request_refresh()

    async def retry(self, policy: RetryPolicy, operation: Callable[[], Awaitable[_R]]) -> _R:
        """Run `operation` and replay it while it raises ``ABORTED`` (and
        ``UNAVAILABLE`` when `policy.retry_unavailable` is set), waiting an
        exponentially increasing, fully jittered delay between attempts, and re-raise
        the last error once the attempts run out. Build any idempotency key **once,
        outside the closure**, so every attempt carries the same one."""
        return await _retry(policy, operation)
