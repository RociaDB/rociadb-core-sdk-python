"""The errors every fallible `RociaDbClient` call raises.

One base class, :class:`RociaDbError`, with one subclass per cause, so ``except
RociaDbError`` catches everything and ``except RociaDbStatusError`` (or any other
subclass) narrows to one cause:

=====================================  ==============================================
Subclass                               Raised for
=====================================  ==============================================
:class:`RociaDbStatusError`            the server (or, once the client exists, the
                                       transport) answered with a non-OK gRPC status
:class:`RociaDbConfigError`            a configuration mistake: missing or malformed
                                       host, missing ``AUTH_*`` value, a non-positive
                                       timeout or ``max_file_bytes``
:class:`RociaDbConnectionError`        the initial dial failed
:class:`RociaDbAuthError`              fetching an OAuth2 token failed
:class:`RociaDbEncodeError`            a value could not be serialized to JSON
:class:`RociaDbDecodeError`            a response could not be decoded (bad JSON,
                                       mispaired ids, an unreadable `FileTimestamp`)
:class:`RociaDbIoError`                an I/O object the caller supplied failed: an
                                       upload chunk source that raised, or a download
                                       writer that refused bytes
:class:`RociaDbValidationError`        a client-side rule on one call's arguments
:class:`RociaDbChecksumMismatchError`  a verified download hashed to something other
                                       than the stored checksum
:class:`RociaDbSizeMismatchError`      a verified download delivered a different
                                       number of bytes than the stored size
=====================================  ==============================================

The predicates (:meth:`RociaDbError.is_not_found` and the others) and the `code` /
`reason` attributes live on the base class, so they are safe to call on any caught
error: only a :class:`RociaDbStatusError` ever answers ``True`` or carries a code.
New subclasses may be added in a minor release; keep a generic ``except RociaDbError``
fallback.
"""

from __future__ import annotations

import json
from typing import Any, Optional

import grpc
import grpc.aio


class RociaDbError(Exception):
    """Base class of every error the SDK raises."""

    #: The gRPC status code, for a :class:`RociaDbStatusError`; ``None`` otherwise.
    code: Optional[grpc.StatusCode] = None
    #: The server's ``reason`` trailing metadata, for a :class:`RociaDbStatusError`.
    #:
    #: ``invalid_argument``, ``not_found``, ``already_exists``, ``permission_denied``,
    #: ``unauthenticated``, ``internal``, and from rocia-db 1.0.0 ``tenant_purging``,
    #: ``installation_purging``, ``installation_purged`` (``FAILED_PRECONDITION``),
    #: ``storage_quota_exceeded``, ``disk_full`` (``RESOURCE_EXHAUSTED``),
    #: ``write_timeout``, ``storage_unavailable`` and ``purge_marks_stale``
    #: (``UNAVAILABLE``). ``None`` when the status carried none, which includes a
    #: client-side ``DEADLINE_EXCEEDED`` from `RociaDbBuilder.request_timeout`.
    reason: Optional[str] = None

    def is_unauthenticated(self) -> bool:
        """``UNAUTHENTICATED``: the token was rejected.

        Every unary RPC has already refreshed the token and retried once by the time a
        caller sees this, so it means the refreshed credential was rejected too.
        """
        return bool(self.code == grpc.StatusCode.UNAUTHENTICATED)

    def is_permission_denied(self) -> bool:
        """``PERMISSION_DENIED``: the token is valid but lacks the scope; refreshing
        will not help."""
        return bool(self.code == grpc.StatusCode.PERMISSION_DENIED)

    def is_already_exists(self) -> bool:
        """``ALREADY_EXISTS`` - for example a second edge on a ``(from, label, to)``
        triplet another edge id already holds."""
        return bool(self.code == grpc.StatusCode.ALREADY_EXISTS)

    def is_aborted(self) -> bool:
        """``ABORTED``: a conflict the server expects every caller to replay; see
        `RociaDbClient.retry`."""
        return bool(self.code == grpc.StatusCode.ABORTED)

    def is_not_found(self) -> bool:
        """``NOT_FOUND``: the document, node, edge or file does not exist."""
        return bool(self.code == grpc.StatusCode.NOT_FOUND)

    def is_invalid_argument(self) -> bool:
        """``INVALID_ARGUMENT``: the server refused the request's arguments."""
        return bool(self.code == grpc.StatusCode.INVALID_ARGUMENT)


class RociaDbStatusError(RociaDbError):
    """A gRPC call returned a non-OK status. `code`, `reason` and `operation` are set,
    and `grpc_error` keeps the original `grpc.aio.AioRpcError`."""

    def __init__(self, operation: str, grpc_error: grpc.aio.AioRpcError) -> None:
        self.operation = operation
        self.grpc_error = grpc_error
        self.code = grpc_error.code()
        self.reason = _extract_reason(grpc_error)
        detail = grpc_error.details() or str(self.code)
        super().__init__(f"{operation}: {detail}")


def _extract_reason(grpc_error: grpc.aio.AioRpcError) -> Optional[str]:
    metadata = grpc_error.trailing_metadata()
    if not metadata:
        return None
    for key, value in metadata:
        if key == "reason":
            return value if isinstance(value, str) else value.decode("utf-8")
    return None


class RociaDbConfigError(RociaDbError):
    """A configuration mistake, detected by `RociaDbBuilder.build` before any socket
    is opened."""


class RociaDbConnectionError(RociaDbError):
    """The initial dial failed. Once a client exists, a lost connection arrives as a
    :class:`RociaDbStatusError` carrying ``UNAVAILABLE`` instead.

    Named so that it does not shadow the ``ConnectionError`` builtin.
    """


class RociaDbAuthError(RociaDbError):
    """Fetching an OAuth2 token failed. The message never names the token URL."""


class RociaDbEncodeError(RociaDbError):
    """A value could not be serialized to JSON. `context` names what."""

    def __init__(self, context: str, detail: str) -> None:
        self.context = context
        super().__init__(f"failed to encode {context}: {detail}")


class RociaDbDecodeError(RociaDbError):
    """A response could not be decoded. `context` names what."""

    def __init__(self, context: str, detail: str) -> None:
        self.context = context
        super().__init__(f"failed to decode {context}: {detail}")


class RociaDbIoError(RociaDbError):
    """An I/O object the caller supplied failed. `context` is ``"the upload chunk
    stream"`` or ``"writing the downloaded file"``; the original exception is the
    ``__cause__``."""

    def __init__(self, context: str, cause: BaseException) -> None:
        self.context = context
        super().__init__(f"{context} failed: {cause}")


class RociaDbValidationError(RociaDbError):
    """A client-side rule on one call's arguments: a bad page limit, an oversized
    file, a checksum of the wrong length, a chunk source whose size disagrees with
    ``size_bytes``."""


class RociaDbChecksumMismatchError(RociaDbError):
    """A verified download hashed to `actual` instead of the stored `expected`."""

    def __init__(self, expected: bytes, actual: bytes) -> None:
        self.expected = expected
        self.actual = actual
        super().__init__(
            "downloaded file failed SHA-256 verification: the server reported "
            f"{expected.hex()} but the bytes received hash to {actual.hex()}"
        )


class RociaDbSizeMismatchError(RociaDbError):
    """A verified download delivered `actual` bytes instead of the stored `expected`."""

    def __init__(self, expected: int, actual: int) -> None:
        self.expected = expected
        self.actual = actual
        super().__init__(f"downloaded file is {actual} bytes but the server reported {expected}")


def _encode_json(value: Any, context: str) -> bytes:
    try:
        return json.dumps(value).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise RociaDbEncodeError(context, str(exc)) from exc


def _decode_json(data: bytes, context: str) -> Any:
    try:
        return json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RociaDbDecodeError(context, str(exc)) from exc
