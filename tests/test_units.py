"""Network-free unit tests for the pure helpers."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import logging
from typing import Any, AsyncIterator, List

import grpc
import pytest

from rociadb_sdk import (
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_PAGE_SIZE,
    UPLOAD_CHUNK_BYTES,
    FileTimestamp,
    RetryPolicy,
    RociaDbChecksumMismatchError,
    RociaDbConfigError,
    RociaDbDecodeError,
    RociaDbEncodeError,
    RociaDbError,
    RociaDbIoError,
    RociaDbSizeMismatchError,
    RociaDbValidationError,
    TokenManager,
    TokenResponse,
)
from rociadb_sdk._pagination import _next_pagination_cursor, _page_request
from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk.auth import _parse_token_response
from rociadb_sdk.client import _resolve_endpoint
from rociadb_sdk.document import _decode_document_page
from rociadb_sdk.errors import _decode_json, _encode_json
from rociadb_sdk.file import (
    _chunk_upload_requests,
    _rechunk_upload_requests,
    _require_checksum,
    _resolve_checksum,
    _upload_metadata,
    _validate_file_size,
    _VerifiedDownload,
)
from rociadb_sdk.retry import _delay_ceiling, _full_jitter, _should_retry
from rociadb_sdk.timestamp import _parse_rfc3339
from rociadb_sdk.types import FileTimestamps
from support.idp import MockIdp

MIB = UPLOAD_CHUNK_BYTES
META = _upload_metadata("t", "b", "f", b"\7" * 32, "rid", "application/octet-stream", None)


# --------------------------------------------------------------------------- constants


def test_constants() -> None:
    assert (DEFAULT_PAGE_SIZE, MIB, DEFAULT_MAX_FILE_BYTES, DEFAULT_CONNECT_TIMEOUT) == (
        20,
        1_048_576,
        5 * 1024**3,
        10.0,
    )


# --------------------------------------------------------------------------- timestamps


def nanos(raw: str) -> int:
    return FileTimestamp(raw).unix_nanos()


def test_timestamp_raw_accessors() -> None:
    stamp = FileTimestamp("not a date")
    assert stamp.as_str() == str(stamp) == "not a date"
    assert stamp == FileTimestamp("not a date") and hash(stamp) == hash(FileTimestamp("not a date"))


def test_timestamp_parsing() -> None:
    assert nanos("1970-01-01T00:00:00Z") == 0
    assert nanos("1970-01-01t00:00:01z") == 1_000_000_000
    assert nanos("1970-01-01 01:00:00+01:00") == 0
    assert nanos("1969-12-31T19:00:00-05:00") == 0
    assert nanos("1970-01-01T00:00:00.5Z") == 500_000_000
    assert nanos("1970-01-01T00:00:00.1234567899Z") == 123_456_789
    assert nanos("1969-12-31T23:59:59.5Z") == -500_000_000
    assert FileTimestamp("0001-01-01T00:00:00Z").to_datetime().year == 1
    for raw in ["2000-01-01T00:00:00Z", "2100-12-31T23:59:59Z", "2026-11-29T09:48:00+05:30"]:
        expected = datetime.datetime.fromisoformat(raw.replace("Z", "+00:00"))
        assert FileTimestamp(raw).to_datetime() == expected


@pytest.mark.parametrize(
    ("raw", "problem"),
    [
        ("2024-01-01T00:00:00", "offset"),
        ("2024-01-01", "expected YYYY"),
        ("2024/01/01T00:00:00Z", "expected YYYY"),
        ("2024-13-01T00:00:00Z", "month"),
        ("2023-02-29T00:00:00Z", "day"),
        ("2024-04-31T00:00:00Z", "day"),
        ("2024-01-01T24:00:00Z", "hour"),
        ("2024-01-01T00:60:00Z", "minute"),
        ("2016-12-31T23:59:60Z", "leap second"),
        ("2024-01-01T00:00:00.Z", "decimal point"),
        ("2024-01-01T00:00:00+24:00", "offset hour"),
        ("2024-01-01T00:00:00+01:60", "offset minute"),
        ("2024-01-01T00:00:00+0100", "offset"),
        ("\uff12\uff10\uff12\uff14-01-01T00:00:00Z", "expected YYYY"),
    ],
)
def test_timestamp_rejections(raw: str, problem: str) -> None:
    assert isinstance(_parse_rfc3339(raw), str)
    with pytest.raises(RociaDbDecodeError, match=problem) as caught:
        FileTimestamp(raw).unix_nanos()
    assert caught.value.context == "file timestamp"
    with pytest.raises(RociaDbDecodeError):
        FileTimestamp(raw).to_datetime()


def test_timestamp_error_quote_is_bounded() -> None:
    with pytest.raises(RociaDbDecodeError, match=r"\(truncated\)") as caught:
        FileTimestamp("x" * 500).unix_nanos()
    assert len(str(caught.value)) < 200


# --------------------------------------------------------------------------- json, pages


def test_json_helpers() -> None:
    assert _decode_json(_encode_json({"a": [1, True]}, "doc"), "doc") == {"a": [1, True]}
    with pytest.raises(RociaDbEncodeError, match=r"^failed to encode node json") as encode:
        _encode_json({1, 2}, "node json")
    assert encode.value.context == "node json"
    with pytest.raises(RociaDbDecodeError, match=r"^failed to decode document"):
        _decode_json(b"not json", "document")


def test_page_request() -> None:
    assert _page_request(None, None) == pb.PageRequest(limit=20, cursor="")
    assert _page_request(7, "abc") == pb.PageRequest(limit=7, cursor="abc")
    assert _page_request(10_000, None).limit == 10_000
    for bad in [0, -1, 1.5, True, 2**32]:
        with pytest.raises(RociaDbValidationError):
            _page_request(bad, None)  # type: ignore[arg-type]


def test_next_pagination_cursor() -> None:
    assert _next_pagination_cursor(set(), "a") == "a"
    assert _next_pagination_cursor(set(), None) is None
    assert _next_pagination_cursor({"a", "b"}, "a") is None


def test_decode_document_page() -> None:
    response = pb.ListDocResponse(
        json=[b'{"n":1}', b'{"n":2}'],
        ids=["a", "b"],
        total_count=7,
        page=pb.PageResponse(next_cursor="c"),
    )
    page = _decode_document_page(response, "listed documents", None)
    assert (page.items, page.ids, page.total_count, page.next_cursor) == (
        [{"n": 1}, {"n": 2}],
        ["a", "b"],
        7,
        "c",
    )
    assert _decode_document_page(pb.ListDocResponse(json=[b"1"]), "x", None).ids == []
    with pytest.raises(RociaDbDecodeError, match="1 ids for 2 documents"):
        _decode_document_page(pb.ListDocResponse(json=[b"1", b"2"], ids=["a"]), "x", None)
    with pytest.raises(RociaDbDecodeError, match="item 1: "):
        _decode_document_page(pb.ListDocResponse(json=[b"1", b"{"]), "search results", None)


# --------------------------------------------------------------------------- errors


def test_error_predicates() -> None:
    base = RociaDbValidationError("x")
    assert base.code is None and base.reason is None and not base.is_not_found()
    assert isinstance(RociaDbConfigError("x"), RociaDbError)
    assert "deadbeef" not in str(RociaDbSizeMismatchError(5, 4))
    mismatch = RociaDbChecksumMismatchError(b"\xde\xad", b"\xbe\xef")
    assert "dead" in str(mismatch) and "beef" in str(mismatch)


def test_host_parsing() -> None:
    assert _resolve_endpoint("https://db.example.com") == ("db.example.com:443", True)
    assert _resolve_endpoint("https://db.example.com:443") == ("db.example.com:443", True)
    assert _resolve_endpoint("http://127.0.0.1:50051/") == ("127.0.0.1:50051", False)
    assert _resolve_endpoint("localhost:50051") == ("localhost:50051", False)
    assert _resolve_endpoint("http://[::1]:50051") == ("[::1]:50051", False)
    for bad in [
        "http://127.0.0.1:50051/v1",
        "http://127.0.0.1:50051?debug=1",
        "http://127.0.0.1:50051?",
        "http://127.0.0.1:50051#note",
        "http://user:pass@127.0.0.1:50051",
        "ftp://127.0.0.1:21",
        "http://",
        "http://host:notaport",
    ]:
        with pytest.raises(RociaDbConfigError):
            _resolve_endpoint(bad)


# --------------------------------------------------------------------------- retry


def test_retry_policy() -> None:
    policy = RetryPolicy()
    assert [_delay_ceiling(policy, r) for r in [0, 1, 2, 3, 4, 5, 100]] == [
        0.1,
        0.2,
        0.4,
        0.8,
        1.6,
        2.0,
        2.0,
    ]
    assert all(0 <= _full_jitter(0.05) <= 0.05 for _ in range(100)) and _full_jitter(0) == 0

    class Status(RociaDbError):
        def __init__(self, code: grpc.StatusCode) -> None:
            self.code = code

    assert _should_retry(policy, Status(grpc.StatusCode.ABORTED))
    assert not _should_retry(policy, Status(grpc.StatusCode.UNAVAILABLE))
    assert _should_retry(RetryPolicy(retry_unavailable=True), Status(grpc.StatusCode.UNAVAILABLE))
    assert not _should_retry(RetryPolicy(retry_unavailable=True), Status(grpc.StatusCode.NOT_FOUND))
    assert not _should_retry(policy, ValueError())


# --------------------------------------------------------------------------- uploads


async def source(total: int, read: int) -> AsyncIterator[bytes]:
    done = 0
    while done < total:
        size = min(read, total - done)
        yield bytes([done % 256]) * size
        done += size


async def collect(stream: AsyncIterator[pb.UploadRequest]) -> List[pb.UploadRequest]:
    return [message async for message in stream]


async def sizes(total: int, read: int, declared: int | None = None) -> List[int]:
    messages = await collect(
        _rechunk_upload_requests(META, total if declared is None else declared, source(total, read))
    )
    return [len(m.chunk) for m in messages]


async def test_rechunk_shapes() -> None:
    assert await sizes(0, 65_536) == [0]
    assert await sizes(1, 65_536) == [1]
    assert await sizes(MIB, 65_536) == [MIB]
    assert await sizes(MIB + 1, 65_536) == [MIB, 1]
    assert await sizes(3 * MIB, 512 * 1024) == [MIB, MIB, MIB]
    assert await sizes(3 * MIB + 5, 3 * MIB + 5) == [MIB, MIB, MIB, 5]


async def test_rechunk_metadata_and_bytes() -> None:
    data = bytes(i % 253 for i in range(MIB + 100))
    metadata = _upload_metadata(
        "t",
        "b",
        "f",
        b"\1" * 32,
        "rid",
        "text/plain",
        FileTimestamps("2020-01-01T00:00:00Z", FileTimestamp("2021-01-01T00:00:00Z")),
    )

    async def pieces() -> AsyncIterator[bytes]:
        for offset in range(0, len(data), 70_001):
            yield data[offset : offset + 70_001]

    first, second = await collect(_rechunk_upload_requests(metadata, len(data), pieces()))
    assert (first.tenant_id, first.size_bytes, first.content_type, first.request_id) == (
        "t",
        len(data),
        "text/plain",
        "rid",
    )
    assert (first.created_at, first.updated_at) == ("2020-01-01T00:00:00Z", "2021-01-01T00:00:00Z")
    assert second.tenant_id == "" and second.request_id == "" and second.checksum == b""
    assert first.chunk + second.chunk == data


async def test_rechunk_overshoot_and_short() -> None:
    with pytest.raises(RociaDbValidationError, match=r"more data than size_bytes \(1000 bytes\)"):
        await sizes(2000, 500, 1000)
    emitted: List[int] = []
    with pytest.raises(RociaDbValidationError):
        async for message in _rechunk_upload_requests(META, 2 * MIB, source(2 * MIB + 1, 65_536)):
            emitted.append(len(message.chunk))
    assert emitted == [MIB]  # the chunk completing the declared total is never emitted
    with pytest.raises(RociaDbValidationError, match="sent 500 bytes but size_bytes declared 1000"):
        await sizes(500, 500, 1000)


async def test_rechunk_source_failures(caplog: pytest.LogCaptureFixture) -> None:
    reads = 0

    async def failing() -> AsyncIterator[bytes]:
        nonlocal reads
        reads += 1
        yield b"\0" * 10
        reads += 1
        raise OSError("EIO")

    with pytest.raises(RociaDbIoError) as caught:
        await collect(_rechunk_upload_requests(META, 100, failing()))
    assert caught.value.context == "the upload chunk stream" and reads == 2

    for size in [10, MIB, MIB + 10]:

        async def failing_after_all(size: int = size) -> AsyncIterator[bytes]:
            yield b"\0" * size
            raise OSError("EIO after the end")

        with caplog.at_level(logging.WARNING, logger="rociadb_sdk"):
            messages = await collect(_rechunk_upload_requests(META, size, failing_after_all()))
        assert sum(len(m.chunk) for m in messages) == size
    assert sum("every declared byte" in r.getMessage() for r in caplog.records) == 3

    async def failing_at_once() -> AsyncIterator[bytes]:
        raise OSError("EIO")
        yield b""  # pragma: no cover

    with pytest.raises(RociaDbIoError):
        await collect(_rechunk_upload_requests(META, 0, failing_at_once()))
    with pytest.raises(RociaDbIoError):
        await collect(_rechunk_upload_requests(META, 3, ["abc"]))  # type: ignore[list-item]


async def test_rechunk_closes_an_abandoned_source() -> None:
    closed = False

    async def endless() -> AsyncIterator[bytes]:
        nonlocal closed
        try:
            while True:
                yield b"\0" * MIB
        finally:
            closed = True

    stream = _rechunk_upload_requests(META, 10 * MIB, endless())
    await stream.__anext__()
    await stream.aclose()  # type: ignore[attr-defined]
    assert closed


def test_chunk_upload_requests() -> None:
    assert [len(m.chunk) for m in _chunk_upload_requests(META, b"")] == [0]
    messages = list(_chunk_upload_requests(META, b"\0" * (2 * MIB + 3)))
    assert [len(m.chunk) for m in messages] == [MIB, MIB, 3]
    assert messages[0].size_bytes == 2 * MIB + 3 and messages[1].file_id == ""


async def test_size_and_checksum_helpers() -> None:
    _validate_file_size(10, 10)
    with pytest.raises(RociaDbValidationError, match="10-byte max_file_bytes"):
        _validate_file_size(11, 10)
    assert _require_checksum(b"\0" * 32) == b"\0" * 32
    with pytest.raises(RociaDbValidationError, match="exactly 32 bytes"):
        _require_checksum(b"\0" * 31)
    data = b"\5" * (3 * MIB + 1)
    assert await _resolve_checksum(data, None) == hashlib.sha256(data).digest()
    assert await _resolve_checksum(data, b"\1" * 32) == b"\1" * 32


def test_verified_download() -> None:
    data = b"hello world"
    digest = hashlib.sha256(data).digest()
    ok = _VerifiedDownload(11)
    ok.record(data[:5])
    ok.record(data[5:])
    assert ok.finish(digest) == 11
    with pytest.raises(RociaDbSizeMismatchError):
        _VerifiedDownload(4).record(data)
    short = _VerifiedDownload(12)
    short.record(data)
    with pytest.raises(RociaDbSizeMismatchError):
        short.finish(digest)
    corrupt = _VerifiedDownload(11)
    corrupt.record(b"hello World")
    with pytest.raises(RociaDbChecksumMismatchError) as caught:
        corrupt.finish(digest)
    assert caught.value.expected == digest


# --------------------------------------------------------------------------- auth


def test_parse_token_response(caplog: pytest.LogCaptureFixture) -> None:
    assert _parse_token_response({"access_token": "a", "expires_in": 3600}).token_type == "Bearer"
    assert _parse_token_response({"access_token": "a", "expires_in": 3600.9}).expires_in == 3600
    assert _parse_token_response({"access_token": "a", "expires_in": " 3600 "}).expires_in == 3600
    assert _parse_token_response({"access_token": "a", "expires_in": "12.5"}).expires_in == 12
    assert (
        _parse_token_response(
            {"access_token": "a", "expires_in": 1, "token_type": "bearer"}
        ).token_type
        == "bearer"
    )
    with caplog.at_level(logging.WARNING, logger="rociadb_sdk"):
        assert _parse_token_response({"access_token": "a"}).expires_in == 300
    assert "expires_in" in caplog.text
    from rociadb_sdk import RociaDbAuthError

    bodies: List[Any] = [
        None,
        [],
        {},
        {"access_token": ""},
        {"access_token": "a", "expires_in": -1},
        {"access_token": "a", "expires_in": "soon"},
        {"access_token": "a", "expires_in": True},
        {"access_token": "a", "expires_in": 1, "token_type": 5},
    ]
    for body in bodies:
        with pytest.raises(RociaDbAuthError):
            _parse_token_response(body)
    assert "a" not in repr(TokenResponse("a", 1, "Bearer")).replace("access_token", "").replace(
        "Bearer", ""
    ).replace("redacted", "")


async def test_token_manager_against_the_mock_idp(idp: MockIdp) -> None:
    manager = await TokenManager.create(idp.url, "id", "secret")
    assert manager.metadata() == (("authorization", "Bearer token-1"),)
    assert "secret" not in repr(manager)
    for expires_in, expected in [(600, 400.0), (3, 2.0), (1, 1.0), (9, 6.0), (6, 5.0)]:
        idp.expires_in = expires_in
        await manager.refresh_now()
        assert manager.refresh_interval() == expected, expires_in
    idp.expires_in = 10
    await manager.refresh_now()
    before = idp.requests
    await manager.ensure_fresh(5.0)
    assert idp.requests == before
    await manager.ensure_fresh(20.0)
    assert idp.requests == before + 1


async def test_refresh_now_coalesces_failures_too(idp: MockIdp) -> None:
    from rociadb_sdk import RociaDbAuthError

    manager = await TokenManager.create(idp.url, "id", "secret")
    idp.delay = 0.05
    await asyncio.gather(*(manager.refresh_now() for _ in range(3)))
    assert idp.requests == 2
    idp.failures = 1
    results = await asyncio.gather(
        *(manager.refresh_now() for _ in range(2)), return_exceptions=True
    )
    assert all(isinstance(r, RociaDbAuthError) for r in results) and idp.requests == 3
    assert manager.metadata() == (("authorization", "Bearer token-2"),)
    idp.delay = 0.0
    await manager.refresh_now()
    assert idp.requests == 4


async def test_background_refresh_wakes_backs_off_and_stops(idp: MockIdp) -> None:
    manager = await TokenManager.create(idp.url, "id", "secret")
    guard = manager.spawn_refresh(60.0)
    idp.failures = 1
    manager.request_refresh()

    async def wait_for(count: int, timeout: float) -> None:
        for _ in range(int(timeout / 0.01)):
            if idp.requests >= count:
                return
            await asyncio.sleep(0.01)

    await wait_for(2, 1.0)
    assert idp.requests == 2  # the wake-up attempted a refresh, which failed
    await wait_for(3, 3.0)
    assert idp.requests == 3  # retried on a ~1 s backoff, not the 60 s interval
    assert manager.metadata() == (("authorization", "Bearer token-3"),)
    await guard.aclose()
    manager.request_refresh()
    await asyncio.sleep(0.05)
    assert idp.requests == 3


async def test_fetch_token_timeout_and_errors(idp: MockIdp) -> None:
    from rociadb_sdk import RociaDbAuthError, fetch_token

    idp.failure_status = 401
    idp.failures = 1
    with pytest.raises(RociaDbAuthError, match="HTTP 401"):
        await fetch_token(idp.url, "id", "secret")
    idp.delay = 0.5
    with pytest.raises(RociaDbAuthError, match="token request failed"):
        await fetch_token(idp.url, "id", "secret", timeout=0.05)
    idp.delay = 0.0
    with pytest.raises(RociaDbAuthError) as refused:
        await fetch_token("http://127.0.0.1:1/token", "id", "secret")
    assert "127.0.0.1" not in str(refused.value)
