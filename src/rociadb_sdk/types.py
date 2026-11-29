"""Public data shapes returned by, or passed into, `RociaDbClient` calls.

Every optional per-call parameter travels in an options dataclass passed as the last
argument (`WriteOptions`, `DocumentWriteOptions`, `FileUploadOptions`,
`FileStreamUploadOptions`), and every input or result is a frozen dataclass.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Generic, List, Optional, Sequence, TypeVar

from rociadb_sdk.timestamp import FileTimestamp, TimestampInput

T = TypeVar("T")


@dataclass(frozen=True)
class Page(Generic[T]):
    """One page of a cursor-paginated listing.

    `next_cursor` is ``None`` exactly when there is no further page - **the only
    end-of-list signal**: a page can legitimately be short or empty mid-listing. The
    cursor is opaque and must be passed back unchanged.
    """

    items: List[T]
    next_cursor: Optional[str]


@dataclass(frozen=True)
class DocumentPage(Page[T]):
    """One page of documents, with the total number of matching documents.

    `total_count` costs nothing on `list_documents`, an index count on
    `search_documents`, and is **expensive** on `query_documents` (the server filters
    the whole candidate set): cache it rather than polling.

    `ids[i]` is the id `items[i]` is stored under - the only way to learn it for a
    document whose JSON does not repeat it. Empty from a server older than rocia-db
    1.0.0; any other length that does not match `items` is refused with
    `RociaDbDecodeError`.
    """

    total_count: int
    ids: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class CollectionInfo:
    """One document collection together with the number of documents it holds."""

    collection: str
    count: int


@dataclass(frozen=True)
class WriteOptions:
    """Options for a write whose only tunable is its idempotency key:
    `delete_document`, `put_node`, `delete_edge` and `delete_file`.

    The server deduplicates a write on ``(tenant, operation, target, request_id)``.
    Left unset, the SDK generates a fresh key per call - ``put_document:{collection}:
    <uuid>``, ``delete_document:{collection}:<uuid>``, ``put_node:<uuid>``,
    ``add_edge:<uuid>``, ``delete_edge:<uuid>``, ``upload_file:<uuid>``,
    ``delete_file:<uuid>`` - which protects against a network replay of one call but
    not against issuing the same logical write twice. Supply your own, and reuse it on
    every retry, when a replay must not write twice. Markers expire after the server's
    ``gc.request_ttl_secs`` (24 hours by default).
    """

    request_id: Optional[str] = None


@dataclass(frozen=True)
class NodeBinding:
    """The graph node `put_document` also upserts: ``"{label}:{document_id}"`` in
    `graph`, carrying ``{"collection": .., "id": ..}`` as its properties."""

    label: str
    graph: str


@dataclass(frozen=True)
class DocumentWriteOptions:
    """Options for `put_document`. With `node_binding`, the node write reuses the
    document's `request_id` (the dedup scope includes the operation, so the two
    markers cannot collide and replaying the whole call stays idempotent)."""

    request_id: Optional[str] = None
    node_binding: Optional[NodeBinding] = None


class DocumentQueryOperator(StrEnum):
    """`QueryDoc` filter operator.

    ``CONTAINS`` is a case-insensitive substring match; a term shorter than three
    characters is not indexable, and a query in which no filter is indexable is refused
    with ``INVALID_ARGUMENT`` - pair a short term with an ``EQ`` or ``IN`` filter.
    """

    EQ = "eq"
    IN = "in"
    CONTAINS = "contains"


class DocumentQuerySortDirection(StrEnum):
    """`QueryDoc` sort direction."""

    ASC = "asc"
    DESC = "desc"


@dataclass(frozen=True)
class DocumentQueryFilter:
    """One `QueryDoc` filter. Filters are combined with AND. ``EQ`` and ``CONTAINS``
    take one value, ``IN`` the set to match."""

    field: str
    operator: DocumentQueryOperator
    values: Sequence[Any]


@dataclass(frozen=True)
class DocumentQuerySort:
    """One `QueryDoc` sort level, applied in order; results are always tie-broken by
    document id, so ordering is stable across pages."""

    field: str
    direction: DocumentQuerySortDirection


@dataclass(frozen=True)
class NodeInput:
    """One node to write with `put_nodes`."""

    node_id: str
    value: Any
    request_id: Optional[str] = None


@dataclass(frozen=True)
class EdgeInput:
    """One directed edge to write with `add_edge` / `add_edges`.

    `from_id` / `to_id` carry the wire's ``from`` / ``to`` (``from`` is a Python
    keyword). A ``(from, label, to)`` triplet designates at most one edge: a second
    edge id on a taken triplet fails with ``ALREADY_EXISTS``; reusing an edge id on its
    own triplet replaces its properties.
    """

    edge_id: str
    from_id: str
    to_id: str
    label: str
    value: Any
    request_id: Optional[str] = None


@dataclass(frozen=True)
class Edge(Generic[T]):
    """One edge read back with `get_edge`: the same fields `add_edge` takes, so it can
    be written back directly. Its JSON is normalized on write (sorted keys, no
    whitespace)."""

    edge_id: str
    from_id: str
    to_id: str
    label: str
    value: T


@dataclass(frozen=True)
class Neighbor:
    """A raw graph neighbor: the node it points to and the edge that reaches it."""

    node_id: str
    edge_id: str


@dataclass(frozen=True)
class NeighborNode(Neighbor, Generic[T]):
    """A graph neighbor together with its decoded node payload."""

    value: T


@dataclass(frozen=True)
class FileMetadata:
    """File metadata returned by `stat_file`.

    `checksum` is the SHA-256 the uploader **declared**: the server never hashed the
    payload to check it (see `download_file_verified`). The dates are `FileTimestamp`s:
    the raw string, parsed only when asked.
    """

    size_bytes: int
    content_type: str
    checksum: bytes
    created_at: FileTimestamp
    updated_at: FileTimestamp


@dataclass(frozen=True)
class FileTimestamps:
    """Dates to record on an upload instead of the time of the upload - a restore, a
    copy between installations. Both must be RFC 3339; the server refuses anything
    else, or a `created_at` later than `updated_at`, with ``INVALID_ARGUMENT`` before
    any chunk is written. A `FileMetadata`'s timestamps can be passed straight in. A
    server older than rocia-db 1.0.0 ignores both."""

    created_at: TimestampInput
    updated_at: TimestampInput


@dataclass(frozen=True)
class FileUploadOptions:
    """Options for `upload_file`. `checksum`, when given, must be the 32-byte SHA-256
    of the data; it is computed for you otherwise."""

    content_type: str = "application/octet-stream"
    checksum: Optional[bytes] = None
    request_id: Optional[str] = None
    timestamps: Optional[FileTimestamps] = None


@dataclass(frozen=True)
class FileStreamUploadOptions:
    """Options for `upload_file_chunked`: the exact total size and the 32-byte SHA-256
    of the whole file, which travel on the first message before any chunk is read, plus
    the optional fields `FileUploadOptions` also has."""

    size_bytes: int
    checksum: bytes
    content_type: str = "application/octet-stream"
    request_id: Optional[str] = None
    timestamps: Optional[FileTimestamps] = None


@dataclass(frozen=True)
class UploadRequest:
    """One message of a raw, caller-built `upload_file_stream`.

    Every field travels as given; an omitted one is sent as its protobuf default. The
    caller owns the whole contract: metadata and a 32-byte SHA-256 `checksum` on the
    first message, at most 1 MiB per `chunk`, `size_bytes` equal to the sum.
    """

    tenant_id: str = ""
    bucket: str = ""
    file_id: str = ""
    size_bytes: int = 0
    content_type: str = ""
    checksum: bytes = b""
    chunk: bytes = b""
    request_id: str = ""
    created_at: str = ""
    updated_at: str = ""


@dataclass(frozen=True)
class RetryPolicy:
    """How `RociaDbClient.retry` replays an operation. Delays are in seconds.

    `retry_unavailable` also replays ``UNAVAILABLE``; off by default because a
    server-side ``UNAVAILABLE`` can follow a write that landed, so only enable it for
    reads and for writes that carry a caller-supplied ``request_id``.
    """

    max_attempts: int = 3
    base_delay: float = 0.1
    max_delay: float = 2.0
    retry_unavailable: bool = False
