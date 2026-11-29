"""Python client SDK for RociaDB's document, graph, file and tenant gRPC services.

Build a connected client with `RociaDbBuilder`; everything is asynchronous, on
`grpc.aio`.
"""

from __future__ import annotations

from rociadb_sdk._pagination import DEFAULT_PAGE_SIZE
from rociadb_sdk.auth import (
    DEFAULT_TOKEN_REQUEST_TIMEOUT,
    TokenManager,
    TokenRefreshGuard,
    TokenResponse,
    fetch_token,
)
from rociadb_sdk.client import DEFAULT_CONNECT_TIMEOUT, RociaDbBuilder, RociaDbClient
from rociadb_sdk.errors import (
    RociaDbAuthError,
    RociaDbChecksumMismatchError,
    RociaDbConfigError,
    RociaDbConnectionError,
    RociaDbDecodeError,
    RociaDbEncodeError,
    RociaDbError,
    RociaDbIoError,
    RociaDbSizeMismatchError,
    RociaDbStatusError,
    RociaDbValidationError,
)
from rociadb_sdk.file import DEFAULT_MAX_FILE_BYTES, UPLOAD_CHUNK_BYTES
from rociadb_sdk.timestamp import FileTimestamp, TimestampInput
from rociadb_sdk.types import (
    CollectionInfo,
    DocumentPage,
    DocumentQueryFilter,
    DocumentQueryOperator,
    DocumentQuerySort,
    DocumentQuerySortDirection,
    DocumentWriteOptions,
    Edge,
    EdgeInput,
    FileMetadata,
    FileStreamUploadOptions,
    FileTimestamps,
    FileUploadOptions,
    Neighbor,
    NeighborNode,
    NodeBinding,
    NodeInput,
    Page,
    RetryPolicy,
    UploadRequest,
    WriteOptions,
)

__all__ = [
    "DEFAULT_CONNECT_TIMEOUT",
    "DEFAULT_MAX_FILE_BYTES",
    "DEFAULT_PAGE_SIZE",
    "DEFAULT_TOKEN_REQUEST_TIMEOUT",
    "UPLOAD_CHUNK_BYTES",
    "CollectionInfo",
    "DocumentPage",
    "DocumentQueryFilter",
    "DocumentQueryOperator",
    "DocumentQuerySort",
    "DocumentQuerySortDirection",
    "DocumentWriteOptions",
    "Edge",
    "EdgeInput",
    "FileMetadata",
    "FileStreamUploadOptions",
    "FileTimestamp",
    "FileTimestamps",
    "FileUploadOptions",
    "Neighbor",
    "NeighborNode",
    "NodeBinding",
    "NodeInput",
    "Page",
    "RetryPolicy",
    "RociaDbAuthError",
    "RociaDbBuilder",
    "RociaDbChecksumMismatchError",
    "RociaDbClient",
    "RociaDbConfigError",
    "RociaDbConnectionError",
    "RociaDbDecodeError",
    "RociaDbEncodeError",
    "RociaDbError",
    "RociaDbIoError",
    "RociaDbSizeMismatchError",
    "RociaDbStatusError",
    "RociaDbValidationError",
    "TimestampInput",
    "TokenManager",
    "TokenRefreshGuard",
    "TokenResponse",
    "UploadRequest",
    "WriteOptions",
    "fetch_token",
]
