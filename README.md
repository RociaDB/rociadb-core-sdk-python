# RociaDB Python SDK

Typed, asynchronous Python client for RociaDB's gRPC upstream services:
documents, graph, files and tenants — all 23 RPCs behind one client, on
`grpc.aio`.

The SDK handles connection setup, OAuth2 client-credentials authentication with
automatic token refresh, JSON encoding and decoding of payloads, pagination
bookkeeping and the file-upload wire contract, so callers work with plain Python
values instead of hand-building protobuf messages.

It speaks the gRPC contract of **rocia-db 1.0.0**: the `.proto` in
[`proto/`](proto/) is a byte-for-byte copy of the contract published in
[`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks) for that server
release, and [`proto/CONTRACT`](proto/CONTRACT) names the version. An older
server still answers every call; it just leaves out what 1.0.0 added — document
ids on listings, and caller-supplied file dates.

Upgrading from 1.x? See [`CHANGELOG.md`](CHANGELOG.md) for the migration table.

## Contents

- [Installation](#installation)
- [Quick start](#quick-start)
- [Conventions](#conventions)
- [Authentication](#authentication)
- [Errors and retries](#errors-and-retries)
- [Documents](#documents)
- [Graph](#graph)
- [Files](#files)
- [Tenants](#tenants)
- [Transport and TLS](#transport-and-tls)
- [Development](#development)

## Installation

```bash
pip install rociadb-sdk
```

Python 3.11 to 3.15. The only runtime dependencies are `grpcio` and `protobuf`;
the generated stubs ship in the package, so no `protoc` is needed.

## Quick start

```python
import asyncio

from rociadb_sdk import (
    DocumentWriteOptions,
    EdgeInput,
    FileUploadOptions,
    NodeBinding,
    RociaDbBuilder,
)


async def main() -> None:
    client = await (
        RociaDbBuilder()
        .host("http://127.0.0.1:50051")
        .auth_client_credentials("https://example.com/token", "client-id", "client-secret")
        .build()
    )
    async with client:
        # Write a document, and bind a graph node to it in the same call.
        await client.put_document(
            "tenant-1",
            "products",
            "sku-123",
            {"sku": "sku-123", "label": "Widget"},
            DocumentWriteOptions(node_binding=NodeBinding("product", "catalog")),
        )

        product = await client.get_document("tenant-1", "products", "sku-123")

        # Write a second node and relate the two.
        await client.put_node("tenant-1", "catalog", "group:grp-1", {"name": "Widgets"})
        await client.add_edge(
            "tenant-1",
            "catalog",
            EdgeInput("edge-1", "product:sku-123", "group:grp-1", "belongs_to", {"weight": 1}),
        )

        # Upload a file: the SHA-256 digest and the 1 MiB chunking are handled here.
        await client.upload_file(
            "tenant-1",
            "assets",
            "manual.txt",
            b"hello RociaDB",
            FileUploadOptions(content_type="text/plain"),
        )


asyncio.run(main())
```

Build one client and share it: every method is safe to call concurrently from
many tasks. `close()` it on shutdown (or use it as an `async with` context
manager) to stop the background token refresh and close the channel.

## Conventions

### One method per operation

There is exactly one method per server operation. Everything optional travels in
an options dataclass passed as the **last** argument:

- `WriteOptions(request_id=...)` for a write whose only tunable is its
  idempotency key: `delete_document`, `put_node`, `delete_edge`, `delete_file`.
- `DocumentWriteOptions(request_id=..., node_binding=NodeBinding(label, graph))`
  for `put_document`.
- `FileUploadOptions` and `FileStreamUploadOptions` for the two assisted uploads.
- `NodeInput` and `EdgeInput` carry one node or edge to write, by name rather
  than as a run of same-typed positional arguments.

Reads that decode a payload return the decoded JSON, or pass it through a
`decoder=` callable for a typed result:
`await client.get_document(..., decoder=Product.from_dict)`. The SDK does not
validate payloads otherwise. Pagination is `limit`, then `cursor`, always the
last two (optional) arguments, and `tenant_id` is the first argument of every
tenant-scoped call. Durations are seconds.

### Idempotency keys

The server deduplicates a write on `(tenant, operation, target, request_id)`.
Left unset, the SDK mints a fresh `"<operation>:<uuid>"` key per call, which
protects against a network replay of one call but not against the caller
issuing the same logical write twice. Supply your own — and reuse it on every
retry — whenever a replay after a timeout must not write twice:

```python
await client.put_document(
    "tenant-1",
    "products",
    "sku-123",
    {"sku": "sku-123"},
    DocumentWriteOptions(request_id="reindex-job-42:sku-123"),
)
await client.delete_document(
    "tenant-1", "products", "sku-124", WriteOptions(request_id="cleanup-7:sku-124")
)
```

| Call | Generated `request_id` |
| ---- | ---------------------- |
| `put_document` | `put_document:{collection}:<uuid>` |
| `delete_document` | `delete_document:{collection}:<uuid>` |
| `put_node`, `put_nodes` | `put_node:<uuid>` |
| `add_edge`, `add_edges` | `add_edge:<uuid>` |
| `delete_edge` | `delete_edge:<uuid>` |
| `upload_file`, `upload_file_chunked` | `upload_file:<uuid>` |
| `delete_file` | `delete_file:<uuid>` |

`put_document` with a `node_binding` issues two writes and reuses the one key
for both (the dedup scope includes the operation, so they cannot collide, and
replaying the whole call stays idempotent). `upload_file_stream` generates
nothing. Markers expire after the server's `gc.request_ttl_secs`, 24 hours by
default.

### Pagination

Every paginated read returns `Page` (`items`, `next_cursor`), except the three
document reads that also report a total, which return `DocumentPage` (`items`,
`next_cursor`, `total_count`, `ids`). **A `None` `next_cursor` is the only
end-of-list signal** — a page can legitimately be short or empty mid-listing:

```python
cursor = None
while True:
    page = await client.list_documents("tenant-1", "products", 100, cursor)
    for document_id, document in zip(page.ids, page.items):
        print(document_id, document)
    cursor = page.next_cursor
    if cursor is None:
        break
```

The SDK always sends an explicit limit — 20 when you give none — so the page size
never depends on the server's default. A limit that is not a positive integer is
refused locally (`RociaDbValidationError`); the server's ceiling
(`limits.max_page_size`, 200 by default) is left to the server. Cursors are
opaque: pass them back unchanged, to the same call with the same arguments.

## Authentication

`RociaDbBuilder` enables OAuth2 client-credentials auth by default, reading
`AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET` from the environment
unless `auth_client_credentials` supplies them. `build()` fetches the first
token; from then on:

- a background task replaces the token after two thirds of its lifetime, and
  retries a failed refresh with exponential, jittered backoff (about 1 s, 2 s,
  4 s … up to 30 s) until one succeeds;
- **every unary RPC answered `UNAUTHENTICATED` refreshes the token and retries
  itself exactly once** — seeing that status therefore means the refreshed
  credential was rejected too;
- every streaming call refreshes first when less than five seconds of its
  token's lifetime is left, and `upload_file` and the call that opens a download
  also retry once on `UNAUTHENTICATED`. Only `upload_file_chunked` and
  `upload_file_stream` are left to retry by hand: the SDK cannot re-read a source
  you handed over.

Concurrent refreshes coalesce into one request to the IdP, a failed one
included. The token response is read leniently: `expires_in` may be a number or
a numeric string (300 seconds is assumed, with a warning, when it is missing) and
`token_type` defaults to `Bearer`.

`await client.refresh_auth_token()` refreshes now and waits;
`client.invalidate_auth_token()` only wakes the background refresh. Both are
no-ops with `disable_auth()`, which turns the whole mechanism off for a
controlled local deployment. For tokens outside a client, `fetch_token` and
`TokenManager` are exported too.

`UNAUTHENTICATED` means "renew your token"; `PERMISSION_DENIED` means the token
is valid but lacks the scope, and no refresh will help. `tenant_id` is a
business-level partition, **not a security boundary**: any authenticated client
can address any tenant, and per-customer authorization is the calling
application's responsibility.

The SDK logs through the `rociadb_sdk` logger: one `DEBUG` line per RPC with its
identifiers and no payloads, and `WARNING` only for things it worked around on its
own (auth disabled, a non-`https` token URL, a failed background or pre-flight
refresh, a missing `expires_in`). It never logs a token, a client secret, a
client id or a token URL, and none of them appears in a `repr`.

## Errors and retries

Every failure is a `RociaDbError`. Its subclass names the cause:

| Exception | Raised for |
| --- | --- |
| `RociaDbStatusError` | The server answered with a non-OK gRPC status: `code`, `reason` (the server's `reason` trailer) and `operation` are set. A connection lost after the client was built arrives here as `UNAVAILABLE`. |
| `RociaDbConfigError` | A configuration mistake: missing or malformed host, missing `AUTH_*` value, a non-positive timeout or `max_file_bytes`. |
| `RociaDbConnectionError` | The initial dial failed. |
| `RociaDbAuthError` | The IdP failed or refused. |
| `RociaDbEncodeError` / `RociaDbDecodeError` | A value could not be serialized to JSON, or a response could not be decoded. `context` says what. |
| `RociaDbIoError` | An I/O object you supplied failed: an upload source that raised, a download writer that refused bytes. `context` says which. |
| `RociaDbValidationError` | A client-side rule on one call's arguments: page limit, file size, checksum length, a chunk source whose size disagrees with `size_bytes`. |
| `RociaDbChecksumMismatchError` / `RociaDbSizeMismatchError` | A verified download did not match what `stat_file` reported; `expected` and `actual` are set. |

Predicates on every `RociaDbError` cover the codes worth branching on:
`is_unauthenticated()`, `is_permission_denied()`, `is_not_found()`,
`is_invalid_argument()`, `is_already_exists()`, `is_aborted()`.

```python
from rociadb_sdk import RociaDbError

try:
    product = await client.get_document("tenant-1", "products", "sku-123")
except RociaDbError as error:
    if not error.is_not_found():
        raise
    product = None  # "absent" is usually a value in your domain, not a failure
```

`ABORTED` is the one status the server expects every caller to replay, on reads
as well as writes. `client.retry(policy, operation)` replays while the operation
raises `ABORTED` (and `UNAVAILABLE` with `retry_unavailable=True`), with
exponential backoff and full jitter. Build the idempotency key **once, outside the
closure**:

```python
from rociadb_sdk import RetryPolicy, WriteOptions

options = WriteOptions(request_id="import-batch-7:node-1")
await client.retry(
    RetryPolicy(max_attempts=5, base_delay=0.05),
    lambda: client.put_node("tenant-1", "catalog", "node-1", {"ok": True}, options),
)
```

Defaults: `max_attempts=3`, `base_delay=0.1`, `max_delay=2.0`,
`retry_unavailable=False`. A server-side `UNAVAILABLE` can follow a write that
landed, so only enable it for reads and for writes with a caller-supplied
`request_id`.

The 1.0.0 server's `reason` values: `invalid_argument`, `not_found`,
`already_exists`, `permission_denied`, `unauthenticated`, `internal`, plus
`tenant_purging`, `installation_purging`, `installation_purged`
(`FAILED_PRECONDITION`), `storage_quota_exceeded`, `disk_full`
(`RESOURCE_EXHAUSTED`), and `write_timeout`, `storage_unavailable`,
`purge_marks_stale` (`UNAVAILABLE`).

### Timeouts

`connect_timeout` bounds the dial (10 s by default) and `request_timeout` puts a
deadline on every unary RPC (opt-in, no default). An expired deadline raises
`RociaDbStatusError` with `code == grpc.StatusCode.DEADLINE_EXCEEDED`, and is
**per attempt** (the retry after `UNAUTHENTICATED` gets a fresh one). File
transfers are deliberately not covered; bound those with `asyncio.timeout`.

## Documents

```python
await client.put_document(
    tenant_id, collection, document_id, value, options
)  # complete replacement
await client.get_document(tenant_id, collection, document_id, decoder=...)
await client.delete_document(tenant_id, collection, document_id, options)  # idempotent
await client.list_documents(tenant_id, collection, limit, cursor)
await client.search_documents(tenant_id, collection, field, value, limit, cursor)
await client.query_documents(tenant_id, collection, filters, sort, limit, cursor)
await client.list_collections(tenant_id, limit, cursor)
```

- `put_document` replaces the whole body — there is no merge. Read, change and
  write back to update part of a document.
- With a `node_binding`, the node `"{label}:{document_id}"` carrying
  `{"collection", "id"}` is upserted after the document. The two writes are **not
  atomic**; replaying the call is safe.
- Deletes are idempotent: deleting a missing document succeeds, so a wrong id is
  not reported.
- `ids[i]` is the id `items[i]` is stored under — the only way to learn it for a
  document whose JSON does not repeat it. It is empty from a server older than
  1.0.0.
- `total_count` is free on `list_documents`, a count of matching index entries
  on `search_documents`, and **expensive** on `query_documents` (the server
  filters the whole candidate set): cache it rather than polling.

```python
from rociadb_sdk import (
    DocumentQueryFilter as Filter,
    DocumentQueryOperator as Op,
    DocumentQuerySort as Sort,
    DocumentQuerySortDirection as Direction,
)

page = await client.query_documents(
    "tenant-1",
    "products",
    [Filter("category", Op.EQ, ["tools"]), Filter("label", Op.CONTAINS, ["wid"])],
    [Sort("price", Direction.ASC)],
    50,
)
```

Filters combine with AND; `IN` takes the set to match. A `CONTAINS` term shorter
than three characters is not indexable, and a query in which no filter is
indexable is refused with `INVALID_ARGUMENT` — pair a short term with an `EQ` or
`IN` filter. Results are always tie-broken by document id, so ordering is stable
across pages.

## Graph

```python
await client.put_node(tenant_id, graph, node_id, value, options)
await client.get_node(tenant_id, graph, node_id, decoder=...)
await client.put_nodes(tenant_id, graph, nodes)  # iterable of NodeInput
await client.add_edge(tenant_id, graph, edge)  # EdgeInput
await client.add_edges(tenant_id, graph, edges)
await client.get_edge(tenant_id, graph, edge_id)  # Edge
await client.delete_edge(tenant_id, graph, edge_id, options)  # idempotent
await client.neighbors_out(tenant_id, graph, from_id, label, limit, cursor)
await client.neighbors_in(tenant_id, graph, to_id, label, limit, cursor)
await client.neighbor_nodes_out(tenant_id, graph, node_id, label, limit, cursor)
await client.neighbor_nodes_in(tenant_id, graph, node_id, label, limit, cursor)
await client.get_outgoing_neighbor_nodes(tenant_id, graph, node_id, label)
await client.get_incoming_neighbor_nodes(tenant_id, graph, node_id, label)
await client.list_graphs(tenant_id, limit, cursor)
await client.list_nodes(tenant_id, graph, limit, cursor)
```

- `EdgeInput` and `Edge` name the endpoints `from_id` and `to_id` (`from` is a
  Python keyword).
- A `(from, label, to)` triplet designates at most one edge: a second edge id on
  a taken triplet fails with `ALREADY_EXISTS`; reusing an edge id on its own
  triplet replaces its properties.
- `get_edge` returns the same fields `add_edge` takes, so an edge can be read and
  written back. Its JSON is normalized on write (sorted keys, no whitespace).
- `put_nodes` / `add_edges` run at most ten RPCs at once, encode every payload
  before sending anything, and keep writes to the same id in order. They are
  **not atomic**: the first failure cancels the calls in flight and is raised.
- `neighbor_nodes_out` / `neighbor_nodes_in` fetch one neighbor page and the node
  payload of each neighbor on it (ten at a time, order preserved): the cost is
  bounded by `limit`. `get_outgoing_neighbor_nodes` /
  `get_incoming_neighbor_nodes` walk **every** page first — unbounded, so prefer
  the paged form for a node whose degree you do not control.

## Files

### Three upload tiers

| Method | What it does |
| --- | --- |
| `upload_file(t, b, f, data, options)` | In-memory `bytes`. Chunked at 1 MiB, SHA-256 computed unless `options.checksum` gives it, checked against `max_file_bytes`, and replayed once on `UNAUTHENTICATED` under the same `request_id`. |
| `upload_file_chunked(t, b, f, chunks, options)` | Assisted streaming from an iterable or async iterable of `bytes` of any piece size. Re-chunked to 1 MiB, never more than one chunk buffered, total checked against `options.size_bytes`; you supply the 32-byte `options.checksum`. |
| `upload_file_stream(requests)` | Raw escape hatch: every `UploadRequest` goes on the wire as given — no re-chunking, no validation, no generated `request_id`. You own the whole contract. |

```python
import hashlib
import os
from rociadb_sdk import FileStreamUploadOptions

path = "video.mp4"
digest = hashlib.sha256()
with open(path, "rb") as f:
    for piece in iter(lambda: f.read(1 << 20), b""):
        digest.update(piece)

with open(path, "rb") as f:
    await client.upload_file_chunked(
        "tenant-1",
        "media",
        "video.mp4",
        iter(lambda: f.read(64 * 1024), b""),
        FileStreamUploadOptions(os.path.getsize(path), digest.digest(), content_type="video/mp4"),
    )
```

`upload_file_chunked` agrees with the server about what happened: a source with
more bytes than declared, or fewer, raises `RociaDbValidationError`, and one that
raises becomes `RociaDbIoError` — and in every case the call is cancelled, so
**nothing is published**. A source that raises after its last declared byte was
read is forgiven (with a warning) and the upload completes.

`timestamps=FileTimestamps(created_at, updated_at)` records a file's dates instead
of the time of the upload — a restore, or a copy between installations. Both must
be RFC 3339; a `FileMetadata`'s timestamps can be passed straight in. Leave it
unset for a new file.

Replacing a `file_id` is atomic: a download that starts before the commit serves
the old version, one that starts after serves the new one, never a mix.

### Downloads

| Method | Bounded by | Verified |
| --- | --- | --- |
| `await download_file_stream(t, b, f)` → async iterator of `bytes` | one chunk | no |
| `download_file(t, b, f)` → `bytes` | **nothing** | no |
| `download_file_verified(t, b, f)` → `bytes` | the stored size | yes |
| `download_file_verified_to(t, b, f, writer)` → bytes written | one chunk | yes |

```python
import os

with open("report.pdf.part", "wb") as out:
    await client.download_file_verified_to("tenant-1", "docs", "report.pdf", out)
os.replace("report.pdf.part", "report.pdf")
```

The verified downloads stat the file first, then check the byte count
(`RociaDbSizeMismatchError`, raised the moment it overshoots) and the SHA-256
(`RociaDbChecksumMismatchError`). They prove the bytes received are the bytes the
uploader **declared** — the server never checks a checksum against the payload —
so they catch storage corruption and truncation, not an uploader whose digest was
wrong to begin with. `download_file_verified_to` takes anything with a
`write(bytes)` method, sync or async (a binary file, an `asyncio.StreamWriter`
whose `drain()` it awaits, an async file); it calls `flush()` when present and
never closes it. Since a digest is only known at the last byte, **a failed
verification has already written bytes** — write to a temporary name and rename on
success.

`download_file_stream`'s opening call is replayed once on `UNAUTHENTICATED`, and a
missing file fails when it is awaited. Wrap the iterator in
`contextlib.aclosing(...)` to cancel the transfer when you stop early.

### Metadata and listing

`stat_file` returns `FileMetadata`: `size_bytes`, `content_type`, `checksum`, and
`created_at` / `updated_at` as `FileTimestamp`. Nothing in the contract states
the timestamps' format, so they are kept raw — `as_str()` — and parsed on demand
as RFC 3339: `to_datetime()` (an aware UTC `datetime`, microsecond precision) or
`unix_nanos()`. An unreadable value fails the accessor with `RociaDbDecodeError`,
never the `stat_file` call. `list_buckets`, `list_files` and `delete_file`
(idempotent) complete the service.

## Tenants

`list_tenants(limit, cursor)` lists the tenant ids known to the deployment. It is
not scoped to a tenant and not access-controlled: any authenticated token can
call it.

## Transport and TLS

RociaDB does not implement TLS itself: the server listens in plaintext, and in
production TLS terminates at a reverse proxy in front of it. Connect to that
proxy with `https://` (typically port 443); the proxy must speak HTTP/2 end to
end, or every call fails, usually with `UNAVAILABLE`.

```python
import grpc

client = await (
    RociaDbBuilder()
    .host("https://rociadb.internal:443")
    .tls_config(grpc.ssl_channel_credentials(root_certificates=private_ca_pem))
    .http2_keep_alive(30.0, 5.0)  # through a NAT or load balancer
    .connect_timeout(3.0)
    .request_timeout(10.0)
    .max_decoding_message_size(16 << 20)  # above grpc's 4 MiB default
    .max_file_bytes(1 << 30)  # refuse uploads over 1 GiB locally
    .build()
)
```

The host accepts a scheme, a hostname and a port, nothing else: a path, query
string or fragment is a `RociaDbConfigError` rather than silently dropped. TLS
only applies to an `https://` host. `build_with_channel(channel)` builds a client
on a `grpc.aio.Channel` you created (a custom target, a Unix socket, an
in-process test server): auth, `request_timeout` and `max_file_bytes` still
apply, the channel's own settings stand, and `close()` leaves it open. Set the
message size limit on that channel (`grpc.max_receive_message_length`):
`max_decoding_message_size` is refused there with `RociaDbConfigError`, since
grpc only reads it from the channel.

## Development

```bash
uv sync
uv run ruff check && uv run ruff format --check
uv run mypy
uv run pytest
bash scripts/check-proto.sh
```

`pytest` runs the unit tests and the integration suite, which drives the real
client against an in-process gRPC server and a mock OAuth2 identity provider
(`tests/support/`), both bound to `127.0.0.1` — nothing needs to be installed or
running.

`proto/upstream/v1/upstream.proto` is never edited here: it is copied byte for
byte from [`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks) for the
version in `proto/CONTRACT`, and `scripts/check-proto.sh` (also run in CI) fails
if the copy drifts. After adopting a new contract, regenerate the stubs with
`uv run python scripts/generate_proto.py`, then `uv run ruff format src`.

Version numbers follow the policy shared by every RociaDB SDK, in
[`rociadb-sdks/VERSIONING.md`](https://github.com/RociaDB/rociadb-sdks/blob/main/VERSIONING.md):
`MAJOR.MINOR` names a feature set defined there, and a `PATCH` release carries
fixes only — never an addition or a change in behaviour.

Copyright 2026 RociaDB SAS. Licensed under Apache-2.0.
