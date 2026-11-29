# Changelog

All notable changes to this package are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.0.0] - 2026-11-29

A breaking release. The client speaks the **rocia-db 1.0.0** contract and
implements the 2.0 feature set defined in
[`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks): one method per
operation with an options value passed last; authentication, transport and
resilience gain the controls a production deployment needs. Nothing is
deprecated: the 1.x names are gone, and the table below maps every one of them.

### Breaking

- **One method per operation, options last.** Optional per-call parameters move
  from keyword arguments to an options dataclass passed as the last argument.
  Pagination stays `limit` then `cursor`, now positional-or-keyword, so
  `limit=..., cursor=...` calls keep working.

  | 1.x | 2.0 |
  | --- | --- |
  | `await RociaDbClient.connect(host, auth_token_url=.., auth_client_id=.., auth_client_secret=.., disable_auth=.., connect_timeout=..)` | `await RociaDbBuilder().host(host).auth_client_credentials(..).connect_timeout(..).build()` (or `.disable_auth()`) |
  | `put_document(t, c, id, value, request_id=rid)` | `put_document(t, c, id, value, DocumentWriteOptions(request_id=rid))` |
  | `create_document(t, c, id, value, node_label=l, node_graph=g, request_id=rid)` | `put_document(t, c, id, value, DocumentWriteOptions(request_id=rid, node_binding=NodeBinding(l, g)))` — the node write now reuses the document's `request_id` |
  | `delete_document(t, c, id, request_id=rid)` | `delete_document(t, c, id, WriteOptions(request_id=rid))` |
  | `find_documents_by_field(t, c, field, value, limit=.., cursor=.., decoder=..)` | `search_documents(t, c, field, value, limit, cursor, decoder=..)` |
  | `query_documents(t, c, filters=(), sort=(), ...)` | `query_documents(t, c, filters, sort, limit, cursor)` — `filters` and `sort` are required |
  | `DocumentSortDirection` | `DocumentQuerySortDirection` |
  | `put_node(t, g, id, value, request_id=rid)` | `put_node(t, g, id, value, WriteOptions(request_id=rid))` |
  | `add_edge(t, g, edge_id, from_id, to_id, label, value, request_id=rid)` | `add_edge(t, g, EdgeInput(edge_id, from_id, to_id, label, value, request_id=rid))` |
  | `delete_edge(t, g, id, request_id=rid)` | `delete_edge(t, g, id, WriteOptions(request_id=rid))` |
  | `delete_file(t, b, f, request_id=rid)` | `delete_file(t, b, f, WriteOptions(request_id=rid))` |
  | `upload_file(t, b, f, data, content_type=.., checksum=.., request_id=..)` | `upload_file(t, b, f, data, FileUploadOptions(content_type=.., checksum=.., request_id=..))` |
  | `upload_file_chunked(t, b, f, size_bytes, checksum, chunks, content_type=.., request_id=..)` | `upload_file_chunked(t, b, f, chunks, FileStreamUploadOptions(size_bytes, checksum, content_type=.., request_id=..))` |
  | `upload_file_raw(messages)` with `RawUploadMessage` | `upload_file_stream(requests)` with `UploadRequest` (every field optional) |
  | `async for chunk in client.download_file_stream(t, b, f)` | `async for chunk in await client.download_file_stream(t, b, f)` — awaiting it opens the stream, so a missing file fails there |
  | `FileMetadata.created_at` / `updated_at`: `str` | `FileTimestamp` — `as_str()` (or `str()`) gives the 1.x string |
  | `TokenManager(url, id, secret)` + `await get_authorization_header()` | `await TokenManager.create(url, id, secret)` + `metadata()` |
  | `TokenRefreshHandle` | `TokenRefreshGuard` (`stop()`, `aclose()`) |
  | `TokenResponse(access_token, token_type, expires_in)` | `TokenResponse(access_token, expires_in, token_type)` — field order changed |
  | `AuthUnaryUnaryInterceptor`, `AuthUnaryStreamInterceptor`, `AuthStreamUnaryInterceptor` | removed: the token travels as per-call metadata, which is also what lets `build_with_channel` authenticate |
  | `MAX_FILE_BYTES` | `DEFAULT_MAX_FILE_BYTES`, configurable with `RociaDbBuilder.max_file_bytes` |
  | `CHECKSUM_LEN`, `CONCURRENT_REQUESTS` | removed from the public API |

- **New error classes, and configuration mistakes moved.**

  | Failure | 1.x | 2.0 |
  | --- | --- | --- |
  | missing host, host with a path / query / fragment, unparseable host | `RociaDbConnectionError` | `RociaDbConfigError` |
  | missing `AUTH_TOKEN_URL` / `AUTH_CLIENT_ID` / `AUTH_CLIENT_SECRET` | `RociaDbConnectionError` | `RociaDbConfigError` |
  | non-positive connect timeout | `RociaDbValidationError`, raised by the setter | `RociaDbConfigError`, raised by `build()` |
  | failed dial | `RociaDbConnectionError` | `RociaDbConnectionError` |
  | an `upload_file_chunked` source that raises | the source's own exception | `RociaDbIoError` |

  `code` and `reason` now exist on every `RociaDbError` (``None`` except on a
  `RociaDbStatusError`), alongside the predicates.
- **Error messages changed.** A status error reads `"<operation>: <server
  details>"` with the operation spelled out (`"failed to load document: ..."`
  instead of `"GetDoc: ..."`). Encode and decode errors name what failed.
- **Python 3.11 or newer** (`requires-python = ">=3.11,<3.16"`, from
  `">=3.10,<3.15"`): Python 3.10 reached end of life on 2026-10-01, and 3.15 is
  now supported.
- **`add_edge` defaults its `request_id` to `add_edge:<uuid>`** instead of a bare
  UUID, on the single and batch paths alike.
- **Builder setters no longer validate.** Every value is checked by `build()`.
- **`delete_edge` is documented as idempotent**, which is what the server does:
  deleting an edge that does not exist succeeds.

### Added

- **Compatibility with rocia-db 1.0.0**: `proto/upstream/v1/upstream.proto` is a
  byte-for-byte copy of the contract published in
  [`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks)
  (`proto/v1.0.0/rocia.proto`), adding `GetEdge`, document `ids`, file
  `created_at` / `updated_at`, and an `optional` page limit. `proto/CONTRACT`
  names the version, and `scripts/check-proto.sh` — run in CI — fails if the copy
  drifts.
- `get_edge(t, g, edge_id)` → `Edge` (`edge_id`, `from_id`, `to_id`, `label`,
  `value`), the 23rd RPC.
- `DocumentPage.ids`: the id each document on a page is stored under, `ids[i]`
  naming `items[i]`. Empty from a server older than 1.0.0; any other mismatched
  length raises `RociaDbDecodeError`.
- `FileTimestamps` on `FileUploadOptions` / `FileStreamUploadOptions`, to record
  a file's dates instead of the time of the upload.
- `FileTimestamp`: the raw string (`as_str()`), parsed on demand as RFC 3339 by
  `to_datetime()` and `unix_nanos()`, with every field range-checked, leap seconds
  rejected and pre-1970 instants supported. A bad value fails the accessor with
  `RociaDbDecodeError`, never `stat_file`.
- `download_file_verified` and `download_file_verified_to(t, b, f, writer)`: stat
  first, then check the byte count (`RociaDbSizeMismatchError`) and the SHA-256
  (`RociaDbChecksumMismatchError`). The `_to` variant writes into any sync or async
  writer without buffering and returns the byte count.
- `neighbor_nodes_out` / `neighbor_nodes_in`: one neighbor page plus each
  neighbor's payload, bounded by `limit`.
- `client.retry(policy, operation)` with `RetryPolicy` (`max_attempts`,
  `base_delay`, `max_delay`, `retry_unavailable`).
- `is_already_exists()`, `is_aborted()`, `is_not_found()` and
  `is_invalid_argument()`, next to `is_unauthenticated()` and
  `is_permission_denied()`.
- Builder settings: `request_timeout`, `tls_config`, `http2_keep_alive`,
  `max_decoding_message_size`, `max_file_bytes` (5 GiB by default), and
  `build_with_channel(channel)`, which refuses `max_decoding_message_size` with
  `RociaDbConfigError` (grpc reads that limit from the channel).
- **Authentication that recovers on its own**: a background refresh at two
  thirds of the token's lifetime with jittered backoff on failure; every unary RPC
  refreshes and retries once on `UNAUTHENTICATED`, as do `upload_file` (under the
  same `request_id`) and the call opening a download; every streaming call
  refreshes first when under five seconds of lifetime are left. Concurrent
  refreshes share one outcome, failure included.
- `TokenManager.ensure_fresh(margin)`, `refresh_interval()`,
  `spawn_refresh(interval)`; lenient token responses (`expires_in` as a number or
  numeric string, 300 s assumed when absent; `token_type` defaulting to `Bearer`);
  a 30-second deadline on every token request (`DEFAULT_TOKEN_REQUEST_TIMEOUT`).
- `repr()` of the client and the builder shows the host and whether credentials
  are set, never their values.
- Logging through the `rociadb_sdk` logger: one `DEBUG` line per RPC with its
  identifiers and no payloads, `WARNING` only for what the SDK worked around.
- An integration suite running the real client against an in-process gRPC server
  and a mock OAuth2 identity provider (`tests/support/`), a GitHub Actions
  workflow (lint, types, tests on Python 3.11 to 3.15, package contents, contract
  check), and this changelog.

### Changed

- `upload_file_chunked` **agrees with the server about what happened**: the
  chunk that completes the declared size is held until the source confirms it is
  finished, so an over-declared upload is refused before the server ever has a
  complete stream, and every client-side failure cancels the call, so nothing is
  published. A source that raises after its last declared byte is forgiven (with
  a warning) — except for a zero-byte declaration, which would otherwise publish an
  empty file over a stored one.
- `upload_file` hashes a buffer over 1 MiB in a worker thread instead of on the
  event loop.
- `put_nodes` / `add_edges` keep writes to the same id in order and encode every
  payload before sending anything.
- The neighbor walks stop on any repeated cursor, not only an immediate repeat.
- `fetch_token` no longer names the token URL in its error messages.

### Fixed

- **The declared dependency floors now match what the package needs.** The
  generated stubs check their runtime at import time and required `grpcio>=1.83.1`
  and `protobuf>=7.35.1`, while `pyproject.toml` declared `grpcio>=1.60` and
  `protobuf>=4.25`: an install that resolved an older release failed on import.

## [1.0.0]

First stable release. See the
[repository history](https://github.com/RociaDB/rociadb-core-sdk-python/commits/main)
for what it contained.
