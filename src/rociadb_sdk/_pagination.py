"""Pagination helpers shared by every listing RPC."""

from __future__ import annotations

from typing import AbstractSet, Optional

from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk.errors import RociaDbValidationError

#: Page size sent whenever a caller omits `limit`.
DEFAULT_PAGE_SIZE = 20

_MAX_UINT32 = 4_294_967_295


def _page_request(limit: Optional[int], cursor: Optional[str]) -> pb.PageRequest:
    """Build a `PageRequest`, always with an explicit limit (20 by default) so the page
    size never depends on the server's own default.

    A limit that is not an integer in ``1..2**32-1`` is refused before any RPC. The
    server's ceiling (``limits.max_page_size``, 200 by default) is configurable and
    deliberately not duplicated here.
    """
    resolved = DEFAULT_PAGE_SIZE if limit is None else limit
    if (
        isinstance(resolved, bool)
        or not isinstance(resolved, int)
        or not 0 < resolved <= _MAX_UINT32
    ):
        raise RociaDbValidationError(
            f"page limit must be an integer greater than zero, got {limit!r}"
        )
    return pb.PageRequest(limit=resolved, cursor=cursor or "")


def _optional_cursor(cursor: str) -> Optional[str]:
    """Map the protobuf empty-string cursor to ``None``."""
    return cursor or None


def _next_pagination_cursor(seen: AbstractSet[str], next_cursor: Optional[str]) -> Optional[str]:
    """The cursor to follow next, or ``None`` to stop: the server's cursor unless it is
    absent or one already followed (a cycle of any length). A short or empty page never
    stops a walk on its own."""
    if not next_cursor or next_cursor in seen:
        return None
    return next_cursor
