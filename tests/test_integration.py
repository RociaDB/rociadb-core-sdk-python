"""Integration tests: the real client path - builder, channel, auth metadata, generated
stubs, the unary helper, JSON decoding, the streaming paths - against the in-process
server and mock identity provider in ``support/``."""

from __future__ import annotations

import asyncio
import hashlib
import io
import re
from typing import AsyncIterator, List

import grpc
import grpc.aio
import pytest

from rociadb_sdk import (
    UPLOAD_CHUNK_BYTES,
    DocumentQueryFilter,
    DocumentQueryOperator,
    DocumentQuerySort,
    DocumentQuerySortDirection,
    DocumentWriteOptions,
    Edge,
    EdgeInput,
    FileStreamUploadOptions,
    FileTimestamps,
    FileUploadOptions,
    NodeBinding,
    NodeInput,
    RetryPolicy,
    RociaDbAuthError,
    RociaDbBuilder,
    RociaDbChecksumMismatchError,
    RociaDbClient,
    RociaDbConfigError,
    RociaDbConnectionError,
    RociaDbEncodeError,
    RociaDbIoError,
    RociaDbSizeMismatchError,
    RociaDbStatusError,
    RociaDbValidationError,
    UploadRequest,
    WriteOptions,
)
from support.idp import MockIdp
from support.server import FakeRociaDb

T = "tenant-1"
MIB = UPLOAD_CHUNK_BYTES


def patterned(size: int) -> bytes:
    return bytes((i * 31 + 7) % 251 for i in range(size))


async def pieces(data: bytes, size: int) -> AsyncIterator[bytes]:
    for offset in range(0, len(data), size):
        yield data[offset : offset + size]


def sha256(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


# --------------------------------------------------------------------------- documents


async def test_put_get_document_with_generated_key(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    await client.put_document(T, "products", "sku-1", {"sku": "sku-1", "price": 3})
    assert await client.get_document(T, "products", "sku-1") == {"sku": "sku-1", "price": 3}
    request_id = server.calls_of("PutDoc")[-1].request.request_id
    assert re.fullmatch(r"put_document:products:[0-9a-f-]{36}", request_id)


async def test_node_binding_reuses_the_request_id(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    await client.put_document(
        T,
        "products",
        "sku-2",
        {"sku": "sku-2"},
        DocumentWriteOptions(request_id="rid-2", node_binding=NodeBinding("product", "catalog")),
    )
    assert await client.get_node(T, "catalog", "product:sku-2") == {
        "collection": "products",
        "id": "sku-2",
    }
    assert server.calls_of("PutNode")[-1].request.request_id == "rid-2"


async def test_get_document_not_found_carries_reason(client: RociaDbClient) -> None:
    with pytest.raises(RociaDbStatusError) as caught:
        await client.get_document(T, "products", "missing")
    assert caught.value.is_not_found()
    assert caught.value.reason == "not_found"
    assert caught.value.operation == "failed to load document"


async def test_decoder_types_the_result(client: RociaDbClient) -> None:
    await client.put_document(T, "products", "sku-3", {"sku": "sku-3"})
    assert await client.get_document(T, "products", "sku-3", decoder=lambda v: v["sku"]) == "sku-3"


async def test_delete_document_is_idempotent(client: RociaDbClient) -> None:
    await client.put_document(T, "products", "sku-4", {})
    await client.delete_document(T, "products", "sku-4", WriteOptions(request_id="del-1"))
    await client.delete_document(T, "products", "sku-4")
    with pytest.raises(RociaDbStatusError):
        await client.get_document(T, "products", "sku-4")


async def test_list_documents_paginates_with_ids(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    for name in "abcde":
        await client.put_document(T, "letters", name, {"letter": name.upper()})
    seen: List[str] = []
    cursor = None
    pages = 0
    while True:
        page = await client.list_documents(T, "letters", 2, cursor)
        assert page.total_count == 5
        assert [item["letter"] for item in page.items] == [i.upper() for i in page.ids]
        seen += page.ids
        pages += 1
        cursor = page.next_cursor
        if cursor is None:
            break
    assert seen == list("abcde") and pages == 3
    assert server.calls_of("ListDoc")[0].request.page.limit == 2
    await client.list_documents(T, "letters")
    assert server.calls_of("ListDoc")[-1].request.page.limit == 20


async def test_server_without_ids_yields_empty_ids(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    await client.put_document(T, "old", "x", {})
    server.send_ids = False
    page = await client.list_documents(T, "old")
    assert page.ids == [] and len(page.items) == 1


async def test_search_and_query(client: RociaDbClient, server: FakeRociaDb) -> None:
    await client.put_document(T, "people", "p1", {"name": "Ada", "age": 36})
    await client.put_document(T, "people", "p2", {"name": "Alan", "age": 41})
    await client.put_document(T, "people", "p3", {"name": "Grace", "age": 36})
    found = await client.search_documents(T, "people", "age", 36)
    assert found.ids == ["p1", "p3"] and found.total_count == 2
    queried = await client.query_documents(
        T,
        "people",
        [DocumentQueryFilter("age", DocumentQueryOperator.IN, [36, 41])],
        [DocumentQuerySort("age", DocumentQuerySortDirection.DESC)],
        10,
    )
    assert queried.items[0]["name"] == "Alan" and queried.total_count == 3
    sent = server.calls_of("QueryDoc")[-1].request
    assert sent.filters[0].operator == 2 and sent.sort[0].direction == 2


async def test_list_collections(client: RociaDbClient) -> None:
    await client.put_document(T, "c1", "a", {})
    await client.put_document(T, "c1", "b", {})
    page = await client.list_collections(T)
    assert [(i.collection, i.count) for i in page.items] == [("c1", 2)]


async def test_zero_limit_is_refused_before_any_call(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    with pytest.raises(RociaDbValidationError):
        await client.list_documents(T, "letters", 0)
    assert server.calls_of("ListDoc") == []


# --------------------------------------------------------------------------- graph


async def test_nodes_and_graph_listings(client: RociaDbClient, server: FakeRociaDb) -> None:
    await client.put_node(T, "g", "n:1", {"name": "one"}, WriteOptions(request_id="pn-1"))
    await client.put_node(T, "g", "n:2", {"name": "two"})
    assert await client.get_node(T, "g", "n:1") == {"name": "one"}
    assert (await client.list_nodes(T, "g")).items == ["n:1", "n:2"]
    assert "g" in (await client.list_graphs(T)).items
    assert server.calls_of("PutNode")[-1].request.request_id.startswith("put_node:")


async def test_add_get_edge(client: RociaDbClient, server: FakeRociaDb) -> None:
    await client.add_edge(T, "g", EdgeInput("e1", "n:1", "n:2", "knows", {"weight": 1, "a": 2}))
    assert await client.get_edge(T, "g", "e1") == Edge(
        "e1", "n:1", "n:2", "knows", {"a": 2, "weight": 1}
    )
    assert re.fullmatch(
        r"add_edge:[0-9a-f-]{36}", server.calls_of("AddEdge")[-1].request.request_id
    )
    with pytest.raises(RociaDbStatusError) as caught:
        await client.add_edge(T, "g", EdgeInput("e2", "n:1", "n:2", "knows", {}))
    assert caught.value.is_already_exists()
    with pytest.raises(RociaDbStatusError) as missing:
        await client.get_edge(T, "g", "nope")
    assert missing.value.is_not_found()
    await client.delete_edge(T, "g", "nope")


async def test_batches_neighbors_and_hydration(client: RociaDbClient) -> None:
    await client.put_nodes(T, "s", [NodeInput(f"u:{i}", {"n": i}) for i in range(26)])
    await client.add_edges(
        T, "s", [EdgeInput(f"f{i:02d}", "u:0", f"u:{i}", "follows", {}) for i in range(1, 26)]
    )
    first = await client.neighbors_out(T, "s", "u:0", "follows", 10)
    assert len(first.items) == 10 and first.next_cursor
    incoming = await client.neighbors_in(T, "s", "u:3", "follows")
    assert [(n.node_id, n.edge_id) for n in incoming.items] == [("u:0", "f03")]
    hydrated = await client.neighbor_nodes_out(T, "s", "u:0", "follows", 5)
    assert [n.value["n"] for n in hydrated.items] == [1, 2, 3, 4, 5]
    nxt = await client.neighbor_nodes_out(T, "s", "u:0", "follows", 5, hydrated.next_cursor)
    assert nxt.items[0].value["n"] == 6
    back = await client.neighbor_nodes_in(T, "s", "u:7", "follows", decoder=lambda v: v["n"])
    assert [n.value for n in back.items] == [0]
    assert len(await client.get_outgoing_neighbor_nodes(T, "s", "u:0", "follows")) == 25
    assert len(await client.get_incoming_neighbor_nodes(T, "s", "u:25", "follows")) == 1


async def test_put_nodes_keeps_same_id_order(client: RociaDbClient) -> None:
    await client.put_nodes(
        T,
        "o",
        [
            NodeInput("x", {"v": 1}),
            NodeInput("y", {"v": 1}),
            NodeInput("x", {"v": 2}),
            NodeInput("x", {"v": 3}),
        ],
    )
    assert await client.get_node(T, "o", "x") == {"v": 3}


async def test_batch_encodes_everything_first(client: RociaDbClient, server: FakeRociaDb) -> None:
    with pytest.raises(RociaDbEncodeError):
        await client.put_nodes(T, "g", [NodeInput("ok", {}), NodeInput("bad", {1, 2})])
    assert server.calls_of("PutNode") == []


# --------------------------------------------------------------------------- files


async def test_upload_file_chunks_and_stats(client: RociaDbClient, server: FakeRociaDb) -> None:
    data = patterned(2 * MIB + 10)
    await client.upload_file(
        T, "assets", "blob.bin", data, FileUploadOptions(content_type="application/x-test")
    )
    assert server.upload_message_sizes[-1] == [MIB, MIB, 10]
    assert server.upload_first_messages[-1].request_id.startswith("upload_file:")
    metadata = await client.stat_file(T, "assets", "blob.bin")
    assert metadata.size_bytes == len(data)
    assert metadata.content_type == "application/x-test"
    assert metadata.checksum == sha256(data)
    metadata.created_at.to_datetime()
    assert await client.download_file(T, "assets", "blob.bin") == data


async def test_empty_file(client: RociaDbClient, server: FakeRociaDb) -> None:
    await client.upload_file(T, "assets", "empty", b"")
    assert server.upload_message_sizes[-1] == [0]
    assert await client.download_file(T, "assets", "empty") == b""
    assert await client.download_file_verified(T, "assets", "empty") == b""


async def test_timestamps_round_trip(client: RociaDbClient) -> None:
    await client.upload_file(
        T,
        "assets",
        "dated",
        b"x",
        FileUploadOptions(
            timestamps=FileTimestamps("2020-01-02T03:04:05Z", "2021-01-02T03:04:05.5+01:00")
        ),
    )
    metadata = await client.stat_file(T, "assets", "dated")
    assert metadata.created_at.as_str() == "2020-01-02T03:04:05Z"
    assert metadata.updated_at.to_datetime().isoformat() == "2021-01-02T02:04:05.500000+00:00"
    await client.upload_file(
        T,
        "assets",
        "copy",
        b"x",
        FileUploadOptions(timestamps=FileTimestamps(metadata.created_at, metadata.updated_at)),
    )
    assert (
        str((await client.stat_file(T, "assets", "copy")).updated_at)
        == "2021-01-02T03:04:05.5+01:00"
    )


async def test_upload_file_chunked(client: RociaDbClient, server: FakeRociaDb) -> None:
    data = patterned(MIB + 12_345)
    await client.upload_file_chunked(
        T,
        "assets",
        "streamed",
        pieces(data, 64 * 1024),
        FileStreamUploadOptions(len(data), sha256(data), request_id="up-1"),
    )
    assert server.upload_message_sizes[-1] == [MIB, 12_345]
    assert server.upload_first_messages[-1].request_id == "up-1"
    assert await client.download_file_verified(T, "assets", "streamed") == data


async def test_chunked_overshoot_at_exact_multiple_publishes_nothing(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    data = patterned(MIB + 5)
    with pytest.raises(RociaDbValidationError):
        await client.upload_file_chunked(
            T, "assets", "overshoot", pieces(data, 4096), FileStreamUploadOptions(MIB, sha256(data))
        )
    await asyncio.sleep(0.05)
    assert (T, "assets", "overshoot") not in server.files


async def test_chunked_short_source_publishes_nothing(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    with pytest.raises(RociaDbValidationError):
        await client.upload_file_chunked(
            T, "assets", "short", [b"0123456789"], FileStreamUploadOptions(20, sha256(b"x" * 20))
        )
    await asyncio.sleep(0.05)
    assert (T, "assets", "short") not in server.files


async def test_chunked_failing_source_is_io(client: RociaDbClient, server: FakeRociaDb) -> None:
    async def failing() -> AsyncIterator[bytes]:
        yield b"\0" * 100
        raise OSError("disk on fire")

    with pytest.raises(RociaDbIoError) as caught:
        await client.upload_file_chunked(
            T, "assets", "io", failing(), FileStreamUploadOptions(1000, sha256(b"\0" * 1000))
        )
    assert caught.value.context == "the upload chunk stream"
    assert isinstance(caught.value.__cause__, OSError)
    await asyncio.sleep(0.05)
    assert (T, "assets", "io") not in server.files


async def test_upload_file_stream_is_raw(client: RociaDbClient, server: FakeRociaDb) -> None:
    data = b"raw payload"
    await client.upload_file_stream(
        [
            UploadRequest(
                tenant_id=T,
                bucket="assets",
                file_id="raw",
                size_bytes=len(data),
                checksum=sha256(data),
                chunk=data[:3],
                request_id="raw-1",
            ),
            UploadRequest(chunk=data[3:]),
        ]
    )
    assert server.upload_message_sizes[-1] == [3, len(data) - 3]
    assert server.upload_first_messages[-1].content_type == ""
    assert await client.download_file(T, "assets", "raw") == data
    with pytest.raises(RociaDbStatusError) as caught:
        await client.upload_file_stream(
            [
                UploadRequest(
                    tenant_id=T,
                    bucket="assets",
                    file_id="bad",
                    size_bytes=1,
                    checksum=b"abc",
                    chunk=b"x",
                )
            ]
        )
    assert caught.value.is_invalid_argument()


async def test_max_file_bytes_is_local(server: FakeRociaDb) -> None:
    small = await RociaDbBuilder().host(server.address).disable_auth().max_file_bytes(4).build()
    try:
        with pytest.raises(RociaDbValidationError, match="4-byte max_file_bytes"):
            await small.upload_file(T, "assets", "big", b"12345")
        with pytest.raises(RociaDbValidationError):
            await small.upload_file_chunked(
                T, "assets", "big", [], FileStreamUploadOptions(5, b"\0" * 32)
            )
        assert server.calls_of("Upload") == []
        await small.upload_file(T, "assets", "fits", b"1234")
    finally:
        await small.close()


async def test_wrong_checksum_length_is_validation(client: RociaDbClient) -> None:
    with pytest.raises(RociaDbValidationError):
        await client.upload_file(T, "assets", "x", b"x", FileUploadOptions(checksum=b"\0" * 31))


async def test_download_stream_and_missing_file(client: RociaDbClient, server: FakeRociaDb) -> None:
    server.download_chunk_bytes = 1000
    await client.upload_file(T, "assets", "chunks", patterned(10_000))
    stream = await client.download_file_stream(T, "assets", "chunks")
    sizes = []
    async for chunk in stream:
        sizes.append(len(chunk))
        if len(sizes) == 3:
            break
    await stream.aclose()
    assert sizes == [1000, 1000, 1000]
    with pytest.raises(RociaDbStatusError) as caught:
        await client.download_file_stream(T, "assets", "missing")
    assert caught.value.is_not_found()


async def test_verified_download_detects_corruption_and_truncation(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    data = patterned(5000)
    await client.upload_file(T, "assets", "fragile", data)
    server.corrupt_download = lambda d: d[:10] + bytes([d[10] ^ 0xFF]) + d[11:]
    with pytest.raises(RociaDbChecksumMismatchError) as checksum:
        await client.download_file_verified(T, "assets", "fragile")
    assert checksum.value.expected == sha256(data)
    server.corrupt_download = lambda d: d[:4000]
    with pytest.raises(RociaDbSizeMismatchError) as size:
        await client.download_file_verified(T, "assets", "fragile")
    assert (size.value.expected, size.value.actual) == (5000, 4000)
    server.corrupt_download = lambda d: d + b"\0"
    with pytest.raises(RociaDbSizeMismatchError):
        await client.download_file_verified(T, "assets", "fragile")


async def test_verified_download_to_sync_and_async_writers(client: RociaDbClient) -> None:
    data = patterned(300_000)
    await client.upload_file(T, "assets", "to", data)
    sink = io.BytesIO()
    assert await client.download_file_verified_to(T, "assets", "to", sink) == len(data)
    assert sink.getvalue() == data

    class AsyncSink:
        def __init__(self) -> None:
            self.parts: List[bytes] = []
            self.drains = 0

        async def write(self, chunk: bytes) -> None:
            self.parts.append(chunk)

        async def drain(self) -> None:
            self.drains += 1

    async_sink = AsyncSink()
    assert await client.download_file_verified_to(T, "assets", "to", async_sink) == len(data)
    assert b"".join(async_sink.parts) == data and async_sink.drains == len(async_sink.parts)


async def test_verified_download_to_refusing_writer_is_io(client: RociaDbClient) -> None:
    await client.upload_file(T, "assets", "refused", patterned(1000))

    class Refusing:
        def write(self, chunk: bytes) -> None:
            raise OSError("disk full")

    with pytest.raises(RociaDbIoError) as caught:
        await client.download_file_verified_to(T, "assets", "refused", Refusing())
    assert caught.value.context == "writing the downloaded file"


async def test_file_listings_and_idempotent_delete(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    await client.upload_file(T, "assets", "blob", b"x")
    assert "assets" in (await client.list_buckets(T)).items
    assert "blob" in (await client.list_files(T, "assets", 200)).items
    await client.delete_file(T, "assets", "blob", WriteOptions(request_id="df-1"))
    await client.delete_file(T, "assets", "blob")
    assert server.calls_of("Delete")[-1].request.request_id.startswith("delete_file:")
    with pytest.raises(RociaDbStatusError):
        await client.stat_file(T, "assets", "blob")


# --------------------------------------------------------------------------- client


async def test_list_tenants(client: RociaDbClient) -> None:
    await client.put_document(T, "c", "a", {})
    assert T in (await client.list_tenants()).items


async def test_retry_replays_aborted_with_same_key(
    client: RociaDbClient, server: FakeRociaDb
) -> None:
    server.fail_next("PutNode", grpc.StatusCode.ABORTED, 2)
    options = WriteOptions(request_id="same")
    await client.retry(
        RetryPolicy(max_attempts=5, base_delay=0.001),
        lambda: client.put_node(T, "g", "r", {}, options),
    )
    attempts = server.calls_of("PutNode")
    assert len(attempts) == 3 and {c.request.request_id for c in attempts} == {"same"}
    server.fail_next("GetNode", grpc.StatusCode.ABORTED, 10)
    with pytest.raises(RociaDbStatusError) as caught:
        await client.retry(
            RetryPolicy(max_attempts=2, base_delay=0.001), lambda: client.get_node(T, "g", "r")
        )
    assert caught.value.is_aborted() and len(server.calls_of("GetNode")) == 2
    server.clear_failures("GetNode")
    server.fail_next("GetNode", grpc.StatusCode.UNAVAILABLE)
    with pytest.raises(RociaDbStatusError):
        await client.retry(RetryPolicy(base_delay=0.001), lambda: client.get_node(T, "g", "r"))
    server.fail_next("GetNode", grpc.StatusCode.UNAVAILABLE)
    await client.retry(
        RetryPolicy(base_delay=0.001, retry_unavailable=True), lambda: client.get_node(T, "g", "r")
    )


async def test_request_timeout(server: FakeRociaDb) -> None:
    timed = await RociaDbBuilder().host(server.address).disable_auth().request_timeout(0.05).build()
    server.delay("ListTenants", 0.3)
    try:
        with pytest.raises(RociaDbStatusError) as caught:
            await timed.list_tenants()
        assert caught.value.code == grpc.StatusCode.DEADLINE_EXCEEDED
    finally:
        await timed.close()


async def test_build_with_channel_leaves_the_channel_open(server: FakeRociaDb) -> None:
    channel = grpc.aio.insecure_channel(server.target)
    try:
        on_channel = await RociaDbBuilder().disable_auth().build_with_channel(channel)
        await on_channel.list_tenants()
        await on_channel.close()
        await channel.unary_unary("/rocia.v1.TenantService/ListTenants")(
            b"", timeout=5
        )  # still open
        with pytest.raises(RociaDbConfigError, match=r"grpc\.max_receive_message_length"):
            await (
                RociaDbBuilder()
                .disable_auth()
                .max_decoding_message_size(16 << 20)
                .build_with_channel(channel)
            )
    finally:
        await channel.close()


async def test_repr_never_shows_a_credential(auth_client: RociaDbClient) -> None:
    rendered = repr(auth_client)
    assert "auth_enabled=True" in rendered and "secret" not in rendered and "token-" not in rendered
    builder = RociaDbBuilder().auth_client_credentials(
        "https://idp.example/t", "my-id", "s3cr3t-value"
    )
    assert "s3cr3t-value" not in repr(builder) and "my-id" not in repr(builder)
    assert "idp.example" not in repr(builder)


# --------------------------------------------------------------------------- auth


async def test_every_call_carries_the_token(
    auth_client: RociaDbClient, server: FakeRociaDb, idp: MockIdp
) -> None:
    assert idp.last_form is not None and idp.last_form["grant_type"] == ["client_credentials"]
    await auth_client.list_tenants()
    assert server.calls[-1].authorization == f"Bearer token-{idp.requests}"


async def test_unauthenticated_refreshes_and_retries_once(
    auth_client: RociaDbClient, server: FakeRociaDb, idp: MockIdp
) -> None:
    before = idp.requests
    server.fail_next("ListTenants", grpc.StatusCode.UNAUTHENTICATED)
    await auth_client.list_tenants()
    assert idp.requests == before + 1
    calls = server.calls_of("ListTenants")
    assert calls[0].authorization != calls[1].authorization
    server.fail_next("ListGraphs", grpc.StatusCode.UNAUTHENTICATED, 5)
    with pytest.raises(RociaDbStatusError) as caught:
        await auth_client.list_graphs(T)
    assert caught.value.is_unauthenticated() and len(server.calls_of("ListGraphs")) == 2


async def test_failed_refresh_returns_the_original_error(
    auth_client: RociaDbClient, server: FakeRociaDb, idp: MockIdp
) -> None:
    idp.failures = 1
    server.fail_next("ListBuckets", grpc.StatusCode.UNAUTHENTICATED)
    with pytest.raises(RociaDbStatusError) as caught:
        await auth_client.list_buckets(T)
    assert caught.value.is_unauthenticated()


async def test_permission_denied_is_not_retried(
    auth_client: RociaDbClient, server: FakeRociaDb, idp: MockIdp
) -> None:
    before = idp.requests
    server.fail_next("ListFiles", grpc.StatusCode.PERMISSION_DENIED)
    with pytest.raises(RociaDbStatusError) as caught:
        await auth_client.list_files(T, "b")
    assert caught.value.is_permission_denied() and idp.requests == before


async def test_upload_file_replays_under_the_same_request_id(
    auth_client: RociaDbClient, server: FakeRociaDb
) -> None:
    server.fail_next("Upload", grpc.StatusCode.UNAUTHENTICATED)
    await auth_client.upload_file(
        T, "b", "replayed", b"hello", FileUploadOptions(request_id="same-upload")
    )
    assert len(server.calls_of("Upload")) == 2
    assert server.upload_first_messages[-1].request_id == "same-upload"


async def test_download_open_replays_once(auth_client: RociaDbClient, server: FakeRociaDb) -> None:
    await auth_client.upload_file(T, "b", "dl", b"payload")
    server.fail_next("Download", grpc.StatusCode.UNAUTHENTICATED)
    assert await auth_client.download_file(T, "b", "dl") == b"payload"


async def test_streaming_call_refreshes_a_nearly_expired_token(
    server: FakeRociaDb, idp: MockIdp
) -> None:
    idp.expires_in = 3
    idp.on_token = server.accepted_tokens.add
    client = (
        await RociaDbBuilder()
        .host(server.address)
        .auth_client_credentials(idp.url, "c", "s")
        .build()
    )
    try:
        before = idp.requests
        await client.upload_file(T, "b", "fresh", b"x")
        assert idp.requests == before + 1
    finally:
        await client.close()


async def test_refresh_coalesces_and_invalidate_wakes(
    auth_client: RociaDbClient, idp: MockIdp
) -> None:
    before = idp.requests
    idp.delay = 0.05
    await asyncio.gather(*(auth_client.refresh_auth_token() for _ in range(3)))
    assert idp.requests == before + 1
    idp.delay = 0.0
    auth_client.invalidate_auth_token()
    for _ in range(100):
        if idp.requests == before + 2:
            break
        await asyncio.sleep(0.01)
    assert idp.requests == before + 2


async def test_idp_failure_at_build_is_auth_and_hides_the_url(
    server: FakeRociaDb, idp: MockIdp
) -> None:
    idp.failures = 1
    with pytest.raises(RociaDbAuthError) as caught:
        await (
            RociaDbBuilder().host(server.address).auth_client_credentials(idp.url, "c", "s").build()
        )
    assert "127.0.0.1" not in str(caught.value)


# --------------------------------------------------------------------------- build


async def test_missing_auth_env_is_config(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("AUTH_TOKEN_URL", "AUTH_CLIENT_ID", "AUTH_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(RociaDbConfigError, match="AUTH_TOKEN_URL"):
        await RociaDbBuilder().build()


@pytest.mark.parametrize(
    "configure",
    [
        lambda b: b.connect_timeout(0),
        lambda b: b.request_timeout(0),
        lambda b: b.max_file_bytes(0),
        lambda b: b.max_decoding_message_size(0),
        lambda b: b.http2_keep_alive(0, 1),
        lambda b: b.host("http://127.0.0.1:1/v1"),
    ],
)
async def test_bad_configuration_is_config(configure: object) -> None:
    builder = RociaDbBuilder().disable_auth()
    configure(builder)  # type: ignore[operator]
    with pytest.raises(RociaDbConfigError):
        await builder.build()


async def test_unreachable_host_is_connection() -> None:
    with pytest.raises(RociaDbConnectionError):
        await (
            RociaDbBuilder().host("http://127.0.0.1:1").disable_auth().connect_timeout(0.2).build()
        )


def test_client_cannot_be_constructed_directly() -> None:
    with pytest.raises(TypeError):
        RociaDbClient()
