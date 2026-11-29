"""FileService methods, and the pure helpers behind the upload and download paths."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import logging
from dataclasses import dataclass
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Iterable,
    Iterator,
    List,
    Optional,
    Union,
)
from uuid import uuid4

from rociadb_sdk._core import UPLOAD_OPERATION, _ClientCore, _iter_any
from rociadb_sdk._pagination import DEFAULT_PAGE_SIZE, _optional_cursor, _page_request
from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk.errors import (
    RociaDbChecksumMismatchError,
    RociaDbError,
    RociaDbIoError,
    RociaDbSizeMismatchError,
    RociaDbValidationError,
)
from rociadb_sdk.timestamp import FileTimestamp, _timestamp_string
from rociadb_sdk.types import (
    FileMetadata,
    FileStreamUploadOptions,
    FileTimestamps,
    FileUploadOptions,
    Page,
    UploadRequest,
    WriteOptions,
)

_logger = logging.getLogger("rociadb_sdk")

#: Size of every upload message except the last: the server's per-message ceiling, and
#: the only chunk size safe against a server older than 1.0.0-rc.16.
UPLOAD_CHUNK_BYTES = 1_048_576

#: Default of `RociaDbBuilder.max_file_bytes`: the server's default
#: ``limits.max_file_bytes``.
DEFAULT_MAX_FILE_BYTES = 5 * 1024 * 1024 * 1024

_CHECKSUM_LEN = 32
_UPLOAD_SOURCE_CONTEXT = "the upload chunk stream"
_DOWNLOAD_WRITE_CONTEXT = "writing the downloaded file"


@dataclass(frozen=True)
class _UploadMetadata:
    tenant_id: str
    bucket: str
    file_id: str
    content_type: str
    checksum: bytes
    request_id: str
    created_at: str
    updated_at: str

    def first_request(self, size_bytes: int, chunk: bytes) -> pb.UploadRequest:
        return pb.UploadRequest(
            tenant_id=self.tenant_id,
            bucket=self.bucket,
            file_id=self.file_id,
            size_bytes=size_bytes,
            content_type=self.content_type,
            checksum=self.checksum,
            chunk=chunk,
            request_id=self.request_id,
            created_at=self.created_at,
            updated_at=self.updated_at,
        )


def _upload_metadata(
    tenant_id: str,
    bucket: str,
    file_id: str,
    checksum: bytes,
    request_id: Optional[str],
    content_type: str,
    timestamps: Optional[FileTimestamps],
) -> _UploadMetadata:
    return _UploadMetadata(
        tenant_id=tenant_id,
        bucket=bucket,
        file_id=file_id,
        content_type=content_type,
        checksum=checksum,
        request_id=request_id or f"upload_file:{uuid4()}",
        created_at=_timestamp_string(timestamps.created_at) if timestamps else "",
        updated_at=_timestamp_string(timestamps.updated_at) if timestamps else "",
    )


def _validate_file_size(size_bytes: int, max_file_bytes: int) -> None:
    if size_bytes < 0:
        raise RociaDbValidationError("file size must not be negative")
    if size_bytes > max_file_bytes:
        raise RociaDbValidationError(
            f"file is {size_bytes} bytes, which exceeds the client's "
            f"{max_file_bytes}-byte max_file_bytes limit"
        )


def _require_checksum(checksum: bytes) -> bytes:
    if not isinstance(checksum, (bytes, bytearray, memoryview)) or len(checksum) != _CHECKSUM_LEN:
        got = (
            len(checksum)
            if isinstance(checksum, (bytes, bytearray, memoryview))
            else type(checksum).__name__
        )
        raise RociaDbValidationError(
            f"file checksum must be exactly {_CHECKSUM_LEN} bytes (a SHA-256 digest), got {got}"
        )
    return bytes(checksum)


async def _resolve_checksum(data: bytes, checksum: Optional[bytes]) -> bytes:
    """The supplied checksum (length-checked), or the SHA-256 of `data` - hashed in a
    worker thread above 1 MiB, so a multi-gigabyte buffer does not block the loop."""
    if checksum is not None:
        return _require_checksum(checksum)
    if len(data) <= UPLOAD_CHUNK_BYTES:
        return hashlib.sha256(data).digest()
    return await asyncio.to_thread(lambda: hashlib.sha256(data).digest())


def _chunk_upload_requests(metadata: _UploadMetadata, data: bytes) -> Iterator[pb.UploadRequest]:
    """1 MiB chunks, metadata on the first message only, one empty message for a
    zero-byte file (the metadata has to travel on something). Rebuildable, so
    `upload_file` can replay it."""
    view = memoryview(data)
    size = len(view)
    if size == 0:
        yield metadata.first_request(0, b"")
        return
    for offset in range(0, size, UPLOAD_CHUNK_BYTES):
        chunk = bytes(view[offset : offset + UPLOAD_CHUNK_BYTES])
        yield metadata.first_request(size, chunk) if offset == 0 else pb.UploadRequest(chunk=chunk)


async def _rechunk_upload_requests(
    metadata: _UploadMetadata,
    size_bytes: int,
    chunks: Union[AsyncIterable[bytes], Iterable[bytes]],
) -> AsyncIterator[pb.UploadRequest]:
    """Re-chunk a source of arbitrarily-sized pieces into the `upload_file_chunked`
    message sequence, never holding more than one outgoing chunk.

    It agrees with the server about what happened:

    - **An overshoot never publishes.** The declared total is checked against every
      byte in hand before anything is emitted, and the chunk that *completes*
      `size_bytes` is held until the source confirms it has nothing more, so a source
      with more bytes than declared raises `RociaDbValidationError` before the server
      ever has a complete stream.
    - **A short source** raises `RociaDbValidationError` once it ends.
    - **A source that raises** raises `RociaDbIoError` (context ``"the upload chunk
      stream"``) and is not read further - unless every declared byte had already been
      read, in which case the upload completes (with a warning) and the server's verdict
      stands. A zero-byte declaration is never forgiven: that would publish an empty
      file over whatever the `file_id` held.
    """
    source = _iter_any(chunks)
    buffer = bytearray()
    pending = b""
    pending_offset = 0
    total_written = 0
    wrote_any = False
    exhausted = False
    first = True

    def unsent() -> int:
        return len(buffer) + len(pending) - pending_offset

    def emit(length: int) -> pb.UploadRequest:
        nonlocal total_written, wrote_any, first
        piece = bytes(buffer[:length])
        del buffer[:length]
        total_written += length
        wrote_any = True
        request = (
            metadata.first_request(size_bytes, piece) if first else pb.UploadRequest(chunk=piece)
        )
        first = False
        return request

    try:
        while True:
            if total_written + unsent() > size_bytes:
                raise RociaDbValidationError(
                    f"upload_file_chunked received more data than size_bytes "
                    f"({size_bytes} bytes) declared"
                )
            completes_the_file = total_written + UPLOAD_CHUNK_BYTES == size_bytes
            if len(buffer) >= UPLOAD_CHUNK_BYTES and (not completes_the_file or exhausted):
                yield emit(UPLOAD_CHUNK_BYTES)
                continue
            if pending_offset < len(pending):
                take = min(UPLOAD_CHUNK_BYTES - len(buffer), len(pending) - pending_offset)
                buffer.extend(pending[pending_offset : pending_offset + take])
                pending_offset += take
                if pending_offset >= len(pending):
                    pending, pending_offset = b"", 0
                continue
            if not exhausted:
                try:
                    piece = await source.__anext__()
                except StopAsyncIteration:
                    exhausted = True
                    continue
                except Exception as exc:
                    exhausted = True
                    if size_bytes > 0 and total_written + unsent() == size_bytes:
                        _logger.warning(
                            "the upload chunk stream failed after every declared byte had "
                            "been read; completing the upload and reporting the server's "
                            "verdict instead error=%r size_bytes=%d",
                            str(exc),
                            size_bytes,
                        )
                        continue
                    raise RociaDbIoError(_UPLOAD_SOURCE_CONTEXT, exc) from exc
                if not isinstance(piece, (bytes, bytearray, memoryview)):
                    exc = TypeError("the chunk source yielded something other than bytes")
                    raise RociaDbIoError(_UPLOAD_SOURCE_CONTEXT, exc) from exc
                pending, pending_offset = bytes(piece), 0
                continue
            if buffer or not wrote_any:
                yield emit(len(buffer))
                continue
            if total_written != size_bytes:
                raise RociaDbValidationError(
                    f"upload_file_chunked sent {total_written} bytes but size_bytes "
                    f"declared {size_bytes}"
                )
            return
    finally:
        await source.aclose()


def _to_wire_upload_request(message: UploadRequest) -> pb.UploadRequest:
    return pb.UploadRequest(
        tenant_id=message.tenant_id,
        bucket=message.bucket,
        file_id=message.file_id,
        size_bytes=message.size_bytes,
        content_type=message.content_type,
        checksum=message.checksum,
        chunk=message.chunk,
        request_id=message.request_id,
        created_at=message.created_at,
        updated_at=message.updated_at,
    )


class _VerifiedDownload:
    """Hashes and counts a download against what `stat_file` reported. The size is
    checked first: a truncated transfer fails both, and the byte count is the more
    actionable report."""

    def __init__(self, expected_size: int) -> None:
        self._expected_size = expected_size
        self._hash = hashlib.sha256()
        self._written = 0

    def record(self, chunk: bytes) -> None:
        self._hash.update(chunk)
        self._written += len(chunk)
        if self._written > self._expected_size:
            raise RociaDbSizeMismatchError(self._expected_size, self._written)

    def finish(self, expected_checksum: bytes) -> int:
        if self._written != self._expected_size:
            raise RociaDbSizeMismatchError(self._expected_size, self._written)
        digest = self._hash.digest()
        if digest != bytes(expected_checksum):
            raise RociaDbChecksumMismatchError(bytes(expected_checksum), digest)
        return self._written


async def _maybe_await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


async def _write_chunk(writer: Any, chunk: bytes) -> None:
    try:
        await _maybe_await(writer.write(chunk))
        drain = getattr(writer, "drain", None)
        if drain is not None:
            await _maybe_await(drain())
    except Exception as exc:
        raise RociaDbIoError(_DOWNLOAD_WRITE_CONTEXT, exc) from exc


async def _flush(writer: Any) -> None:
    flush = getattr(writer, "flush", None)
    if flush is None:
        return
    try:
        await _maybe_await(flush())
    except Exception as exc:
        raise RociaDbIoError(_DOWNLOAD_WRITE_CONTEXT, exc) from exc


class _FileMixin(_ClientCore):
    async def upload_file(
        self,
        tenant_id: str,
        bucket: str,
        file_id: str,
        data: bytes,
        options: Optional[FileUploadOptions] = None,
    ) -> None:
        """Upload an in-memory file, chunked at 1 MiB. The SHA-256 is computed unless
        ``options.checksum`` supplies it (exactly 32 bytes). A file over
        `max_file_bytes` raises `RociaDbValidationError` before anything is sent.

        On ``UNAUTHENTICATED`` the token is refreshed and the upload replayed once
        under the **same** ``request_id``, so a replay landing on an upload the server
        already committed is absorbed. Replacing an existing `file_id` is atomic.
        """
        options = options or FileUploadOptions()
        data = bytes(data)
        _validate_file_size(len(data), self._max_file_bytes)
        _logger.debug(
            "uploading file tenant_id=%r bucket=%r file_id=%r size_bytes=%d",
            tenant_id,
            bucket,
            file_id,
            len(data),
        )
        checksum = await _resolve_checksum(data, options.checksum)
        metadata = _upload_metadata(
            tenant_id,
            bucket,
            file_id,
            checksum,
            options.request_id,
            options.content_type,
            options.timestamps,
        )
        try:
            await self._upload_raw(_chunk_upload_requests(metadata, data))
        except RociaDbError as error:
            if not await self._refresh_for_replay(UPLOAD_OPERATION, error):
                raise
            await self._upload_raw(_chunk_upload_requests(metadata, data))

    async def upload_file_chunked(
        self,
        tenant_id: str,
        bucket: str,
        file_id: str,
        chunks: Union[AsyncIterable[bytes], Iterable[bytes]],
        options: FileStreamUploadOptions,
    ) -> None:
        """Upload from a source of arbitrarily-sized pieces without buffering it whole -
        the **assisted** streaming tier: pieces are re-chunked to the 1 MiB wire
        contract and the total is checked against ``options.size_bytes``; the caller
        supplies the 32-byte ``options.checksum``, since it travels before any piece is
        read.

        Too many bytes or too few raise `RociaDbValidationError`; a source that raises
        raises `RociaDbIoError`; in every case the call is cancelled, so nothing is
        published. Refreshes the token first when it is nearly expired but is **not**
        replayed on ``UNAUTHENTICATED``: the source cannot be re-read for you - recover
        with `refresh_auth_token` and a fresh source.
        """
        _validate_file_size(options.size_bytes, self._max_file_bytes)
        checksum = _require_checksum(options.checksum)
        _logger.debug(
            "uploading file from a chunk stream tenant_id=%r bucket=%r file_id=%r size_bytes=%d",
            tenant_id,
            bucket,
            file_id,
            options.size_bytes,
        )
        metadata = _upload_metadata(
            tenant_id,
            bucket,
            file_id,
            checksum,
            options.request_id,
            options.content_type,
            options.timestamps,
        )
        await self._upload_raw(_rechunk_upload_requests(metadata, options.size_bytes, chunks))

    async def upload_file_stream(
        self, requests: Union[AsyncIterable[UploadRequest], Iterable[UploadRequest]]
    ) -> None:
        """Upload a caller-built message stream - the **raw** escape hatch, with no
        re-chunking, no validation and no generated ``request_id``. The caller owns the
        whole contract (see `UploadRequest`). Refreshes first, never replayed."""
        _logger.debug("uploading a caller-built file stream")

        async def wire() -> AsyncIterator[pb.UploadRequest]:
            async for message in _iter_any(requests):
                yield _to_wire_upload_request(message)

        await self._upload_raw(wire())

    async def download_file_stream(
        self, tenant_id: str, bucket: str, file_id: str
    ) -> AsyncGenerator[bytes, None]:
        """Open a download and return its chunks as an async iterator.

        Awaiting this opens the stream: the opening call is refreshed and replayed once
        on ``UNAUTHENTICATED`` before any chunk is handed over, and a missing file
        fails here. A failure later in the transfer raises `RociaDbStatusError` from
        the iterator. Close the iterator (``contextlib.aclosing``, or exhaust it) to
        cancel the call early. Nothing checks the bytes - see `download_file_verified`.
        """
        _logger.debug(
            "downloading file tenant_id=%r bucket=%r file_id=%r", tenant_id, bucket, file_id
        )
        return await self._open_download(
            pb.DownloadRequest(tenant_id=tenant_id, bucket=bucket, file_id=file_id)
        )

    async def download_file(self, tenant_id: str, bucket: str, file_id: str) -> bytes:
        """Download a whole file into memory. **Nothing bounds what it allocates** -
        use `download_file_verified` (bounded by the stored size),
        `download_file_stream` or `download_file_verified_to` for a file whose size you
        do not control."""
        pieces: List[bytes] = []
        stream = await self.download_file_stream(tenant_id, bucket, file_id)
        async for chunk in stream:
            pieces.append(chunk)
        return b"".join(pieces)

    async def download_file_verified(self, tenant_id: str, bucket: str, file_id: str) -> bytes:
        """Download a whole file and verify it: `stat_file` first, then the byte count
        (`RociaDbSizeMismatchError`, raised the moment it overshoots) and the SHA-256
        (`RociaDbChecksumMismatchError`).

        **What it proves**: the bytes received are the bytes the uploader *declared*.
        The server never checked the uploader's checksum against the payload, so this
        catches storage corruption and truncation, not an uploader whose digest was
        wrong to begin with.
        """
        metadata = await self.stat_file(tenant_id, bucket, file_id)
        buffer = bytearray()
        await self._download_verified_into(tenant_id, bucket, file_id, metadata, buffer)
        return bytes(buffer)

    async def download_file_verified_to(
        self, tenant_id: str, bucket: str, file_id: str, writer: Any
    ) -> int:
        """The verification of `download_file_verified` with **no buffer**: each chunk
        is hashed and written to `writer` as it arrives. Returns the byte count.

        `writer` is anything with a ``write(bytes)`` method, sync or async: a binary
        file, an `asyncio.StreamWriter` (its ``drain()`` is awaited after each chunk),
        an async file. Its ``flush()``, if any, is called after the checks pass; it is
        never closed. **A failed verification has already written bytes** - write to a
        temporary name and rename on success. A writer that refuses bytes raises
        `RociaDbIoError` with context ``"writing the downloaded file"``.
        """
        metadata = await self.stat_file(tenant_id, bucket, file_id)
        return await self._download_verified_into(tenant_id, bucket, file_id, metadata, writer)

    async def _download_verified_into(
        self, tenant_id: str, bucket: str, file_id: str, metadata: FileMetadata, writer: Any
    ) -> int:
        _logger.debug(
            "downloading file with verification tenant_id=%r bucket=%r file_id=%r size_bytes=%d",
            tenant_id,
            bucket,
            file_id,
            metadata.size_bytes,
        )
        verified = _VerifiedDownload(metadata.size_bytes)
        stream = await self.download_file_stream(tenant_id, bucket, file_id)
        try:
            async for chunk in stream:
                verified.record(chunk)
                if isinstance(writer, bytearray):
                    writer.extend(chunk)
                else:
                    await _write_chunk(writer, chunk)
            written = verified.finish(metadata.checksum)
        finally:
            await stream.aclose()
        if not isinstance(writer, bytearray):
            await _flush(writer)
        return written

    async def stat_file(self, tenant_id: str, bucket: str, file_id: str) -> FileMetadata:
        """Fetch a file's size, content type, declared checksum and dates. The dates are
        `FileTimestamp`s, parsed only when asked, so a server writing another format
        never fails this call."""
        _logger.debug(
            "reading file metadata tenant_id=%r bucket=%r file_id=%r", tenant_id, bucket, file_id
        )
        response = await self._unary(
            "failed to stat file",
            self._files.Stat,
            pb.StatRequest(tenant_id=tenant_id, bucket=bucket, file_id=file_id),
        )
        return FileMetadata(
            size_bytes=response.size_bytes,
            content_type=response.content_type,
            checksum=bytes(response.checksum),
            created_at=FileTimestamp(response.created_at),
            updated_at=FileTimestamp(response.updated_at),
        )

    async def list_buckets(
        self, tenant_id: str, limit: Optional[int] = None, cursor: Optional[str] = None
    ) -> Page[str]:
        """List the buckets holding at least one file."""
        _logger.debug(
            "listing buckets tenant_id=%r limit=%s cursor=%r",
            tenant_id,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to list buckets",
            self._files.ListBuckets,
            pb.ListBucketsRequest(tenant_id=tenant_id, page=_page_request(limit, cursor)),
        )
        return Page(
            items=list(response.buckets), next_cursor=_optional_cursor(response.page.next_cursor)
        )

    async def list_files(
        self,
        tenant_id: str,
        bucket: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> Page[str]:
        """One page of the file ids stored in `bucket`."""
        _logger.debug(
            "listing files tenant_id=%r bucket=%r limit=%s cursor=%r",
            tenant_id,
            bucket,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to list files",
            self._files.ListFiles,
            pb.ListFilesRequest(
                tenant_id=tenant_id, bucket=bucket, page=_page_request(limit, cursor)
            ),
        )
        return Page(
            items=list(response.file_ids), next_cursor=_optional_cursor(response.page.next_cursor)
        )

    async def delete_file(
        self, tenant_id: str, bucket: str, file_id: str, options: Optional[WriteOptions] = None
    ) -> None:
        """Delete one file. **Idempotent**: deleting a file that does not exist
        succeeds. Only the published version is removed; an upload in progress is
        never erased."""
        options = options or WriteOptions()
        _logger.debug("deleting file tenant_id=%r bucket=%r file_id=%r", tenant_id, bucket, file_id)
        await self._unary(
            "failed to delete file",
            self._files.Delete,
            pb.DeleteRequest(
                tenant_id=tenant_id,
                bucket=bucket,
                file_id=file_id,
                request_id=options.request_id or f"delete_file:{uuid4()}",
            ),
        )
