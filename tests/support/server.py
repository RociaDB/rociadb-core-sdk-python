"""An in-process RociaDB server for the integration tests: all four services over a
fake in-memory store, on ``127.0.0.1`` and an ephemeral port.

It reproduces the parts of the contract the SDK depends on - cursor pagination,
``total_count``, document ids, the ``(from, label, to)`` edge uniqueness rule,
idempotent deletes, ``request_id`` deduplication, the 1 MiB upload chunk cap, a
checksum length check that never looks at the bytes, and the ``reason`` trailing
metadata on every error - with scripted per-RPC failures, per-RPC delays, and a
recorder of every call and the ``authorization`` header it carried.

It proves things about the client, never about the real server.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import grpc
import grpc.aio
from google.protobuf import empty_pb2

from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk._pb.upstream.v1 import upstream_pb2_grpc as rpc

MAX_CHUNK = 1_048_576
SERVER_DEFAULT_PAGE = 50

REASONS = {
    grpc.StatusCode.INVALID_ARGUMENT: "invalid_argument",
    grpc.StatusCode.NOT_FOUND: "not_found",
    grpc.StatusCode.ALREADY_EXISTS: "already_exists",
    grpc.StatusCode.PERMISSION_DENIED: "permission_denied",
    grpc.StatusCode.UNAUTHENTICATED: "unauthenticated",
    grpc.StatusCode.INTERNAL: "internal",
    grpc.StatusCode.ABORTED: "aborted",
    grpc.StatusCode.UNAVAILABLE: "storage_unavailable",
}


class RpcFailure(Exception):
    def __init__(self, code: grpc.StatusCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class RecordedCall:
    rpc: str
    authorization: Optional[str]
    request: Any = None


@dataclass
class StoredFile:
    data: bytes
    content_type: str
    checksum: bytes
    created_at: str
    updated_at: str


@dataclass
class StoredEdge:
    from_id: str
    to_id: str
    label: str
    json: bytes


def _page(
    items: List[Any], key: Callable[[Any], str], page: pb.PageRequest
) -> Tuple[List[Any], str]:
    limit = page.limit if page.HasField("limit") else SERVER_DEFAULT_PAGE
    if limit == 0:
        raise RpcFailure(grpc.StatusCode.INVALID_ARGUMENT, "limit must be greater than zero")
    after = base64.urlsafe_b64decode(page.cursor.encode()).decode() if page.cursor else None
    ordered = sorted(items, key=key)
    start = (
        0
        if after is None
        else next((i for i, x in enumerate(ordered) if key(x) > after), len(ordered))
    )
    chunk = ordered[start : start + limit]
    more = start + limit < len(ordered)
    cursor = base64.urlsafe_b64encode(key(chunk[-1]).encode()).decode() if more and chunk else ""
    return chunk, cursor


def _sort_keys(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _sort_keys(value[k]) for k in sorted(value)}
    if isinstance(value, list):
        return [_sort_keys(v) for v in value]
    return value


@dataclass
class FakeRociaDb:
    calls: List[RecordedCall] = field(default_factory=list)
    accepted_tokens: Set[str] = field(default_factory=set)
    upload_first_messages: List[pb.UploadRequest] = field(default_factory=list)
    upload_message_sizes: List[List[int]] = field(default_factory=list)
    download_chunk_bytes: int = 64 * 1024
    corrupt_download: Optional[Callable[[bytes], bytes]] = None
    send_ids: bool = True
    documents: Dict[Tuple[str, str], Dict[str, bytes]] = field(default_factory=dict)
    nodes: Dict[Tuple[str, str, str], bytes] = field(default_factory=dict)
    edges: Dict[Tuple[str, str, str], StoredEdge] = field(default_factory=dict)
    files: Dict[Tuple[str, str, str], StoredFile] = field(default_factory=dict)
    _dedup: Set[Tuple[str, str, str, str]] = field(default_factory=set)
    _failures: Dict[str, List[List[Any]]] = field(default_factory=dict)
    _delays: Dict[str, float] = field(default_factory=dict)
    _server: Optional[grpc.aio.Server] = None
    address: str = ""
    target: str = ""

    # ----------------------------------------------------------------- scripting

    def fail_next(self, rpc_name: str, code: grpc.StatusCode, count: int = 1) -> None:
        self._failures.setdefault(rpc_name, []).append([code, count])

    def clear_failures(self, rpc_name: str) -> None:
        self._failures.pop(rpc_name, None)

    def delay(self, rpc_name: str, seconds: float) -> None:
        self._delays[rpc_name] = seconds

    def calls_of(self, rpc_name: str) -> List[RecordedCall]:
        return [call for call in self.calls if call.rpc == rpc_name]

    # ----------------------------------------------------------------- lifecycle

    async def start(self) -> str:
        server = grpc.aio.server()
        rpc.add_DocumentServiceServicer_to_server(  # type: ignore[no-untyped-call]
            _Documents(self), server
        )
        rpc.add_GraphServiceServicer_to_server(  # type: ignore[no-untyped-call]
            _Graph(self), server
        )
        rpc.add_FileServiceServicer_to_server(  # type: ignore[no-untyped-call]
            _Files(self), server
        )
        rpc.add_TenantServiceServicer_to_server(  # type: ignore[no-untyped-call]
            _Tenants(self), server
        )
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        self._server = server
        self.target = f"127.0.0.1:{port}"
        self.address = f"http://{self.target}"
        return self.address

    async def stop(self) -> None:
        if self._server is not None:
            await self._server.stop(grace=None)

    # ----------------------------------------------------------------- helpers

    async def enter(
        self, rpc_name: str, context: grpc.aio.ServicerContext, request: Any = None
    ) -> None:
        metadata = dict(context.invocation_metadata() or ())
        authorization = metadata.get("authorization")
        self.calls.append(RecordedCall(rpc_name, authorization, request))
        delay = self._delays.get(rpc_name)
        if delay:
            await asyncio.sleep(delay)
        queue = self._failures.get(rpc_name)
        if queue:
            entry = queue[0]
            entry[1] -= 1
            if entry[1] <= 0:
                queue.pop(0)
            raise RpcFailure(entry[0], f"scripted {entry[0].name}")
        if self.accepted_tokens:
            token = (authorization or "").removeprefix("Bearer ")
            if token not in self.accepted_tokens:
                raise RpcFailure(grpc.StatusCode.UNAUTHENTICATED, "token rejected")

    def seen(self, operation: str, tenant: str, target: str, request_id: str) -> bool:
        if not request_id:
            return False
        key = (operation, tenant, target, request_id)
        if key in self._dedup:
            return True
        self._dedup.add(key)
        return False

    def collection(self, tenant: str, name: str) -> Dict[str, bytes]:
        return self.documents.setdefault((tenant, name), {})

    def document_page(
        self, entries: List[Tuple[str, bytes]], page: pb.PageRequest
    ) -> Dict[str, Any]:
        chunk, cursor = _page(entries, lambda e: e[0], page)
        return {
            "json": [e[1] for e in chunk],
            "ids": [e[0] for e in chunk] if self.send_ids else [],
            "total_count": len(entries),
            "page": pb.PageResponse(next_cursor=cursor),
        }


async def _abort(context: grpc.aio.ServicerContext, failure: RpcFailure) -> None:
    await context.abort(
        failure.code,
        failure.message,
        trailing_metadata=(("reason", REASONS.get(failure.code, "internal")),),
    )


def _unary(name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def wrap(handler: Callable[..., Any]) -> Callable[..., Any]:
        async def method(self: Any, request: Any, context: grpc.aio.ServicerContext) -> Any:
            try:
                await self.db.enter(name, context, request)
                return handler(self, request)
            except RpcFailure as failure:
                await _abort(context, failure)

        return method

    return wrap


class _Base:
    def __init__(self, db: FakeRociaDb) -> None:
        self.db = db


class _Documents(_Base, rpc.DocumentServiceServicer):
    @_unary("PutDoc")
    def PutDoc(self, r: pb.PutDocRequest) -> Any:
        if not self.db.seen("PutDoc", r.tenant_id, f"{r.collection}/{r.id}", r.request_id):
            json.loads(r.json)
            self.db.collection(r.tenant_id, r.collection)[r.id] = bytes(r.json)
        return empty_pb2.Empty()

    @_unary("GetDoc")
    def GetDoc(self, r: pb.GetDocRequest) -> Any:
        data = self.db.collection(r.tenant_id, r.collection).get(r.id)
        if data is None:
            raise RpcFailure(grpc.StatusCode.NOT_FOUND, "document not found")
        return pb.GetDocResponse(json=data)

    @_unary("DeleteDoc")
    def DeleteDoc(self, r: pb.DeleteDocRequest) -> Any:
        self.db.collection(r.tenant_id, r.collection).pop(r.id, None)
        return empty_pb2.Empty()

    @_unary("ListDoc")
    def ListDoc(self, r: pb.ListDocRequest) -> Any:
        entries = list(self.db.collection(r.tenant_id, r.collection).items())
        return pb.ListDocResponse(**self.db.document_page(entries, r.page))

    @_unary("FindByField")
    def FindByField(self, r: pb.FindByFieldRequest) -> Any:
        wanted = json.loads(r.value_json)
        entries = [
            (k, v)
            for k, v in self.db.collection(r.tenant_id, r.collection).items()
            if json.loads(v).get(r.field) == wanted
        ]
        return pb.FindByFieldResponse(**self.db.document_page(entries, r.page))

    @_unary("QueryDoc")
    def QueryDoc(self, r: pb.QueryDocRequest) -> Any:
        def matches(doc: Dict[str, Any]) -> bool:
            for f in r.filters:
                values = [json.loads(v) for v in f.values_json]
                if f.operator == pb.QUERY_OPERATOR_CONTAINS:
                    if str(values[0]).lower() not in str(doc.get(f.field, "")).lower():
                        return False
                elif doc.get(f.field) not in values:
                    return False
            return True

        entries = [
            (k, v)
            for k, v in self.db.collection(r.tenant_id, r.collection).items()
            if matches(json.loads(v))
        ]
        if r.sort:
            level = r.sort[0]
            entries.sort(
                key=lambda e: json.loads(e[1])[level.field],
                reverse=level.direction == pb.SORT_DIRECTION_DESC,
            )
            limit = r.page.limit if r.page.HasField("limit") else SERVER_DEFAULT_PAGE
            chunk = entries[:limit]
            return pb.QueryDocResponse(
                json=[e[1] for e in chunk],
                ids=[e[0] for e in chunk],
                total_count=len(entries),
                page=pb.PageResponse(next_cursor=""),
            )
        return pb.QueryDocResponse(**self.db.document_page(entries, r.page))

    @_unary("ListCollections")
    def ListCollections(self, r: pb.ListCollectionsRequest) -> Any:
        infos = [
            pb.CollectionInfo(collection=name, count=len(docs))
            for (tenant, name), docs in self.db.documents.items()
            if tenant == r.tenant_id and docs
        ]
        chunk, cursor = _page(infos, lambda i: i.collection, r.page)
        return pb.ListCollectionsResponse(
            collections=chunk, page=pb.PageResponse(next_cursor=cursor)
        )


class _Graph(_Base, rpc.GraphServiceServicer):
    @_unary("PutNode")
    def PutNode(self, r: pb.PutNodeRequest) -> Any:
        if not self.db.seen("PutNode", r.tenant_id, f"{r.graph}/{r.node_id}", r.request_id):
            self.db.nodes[(r.tenant_id, r.graph, r.node_id)] = bytes(r.json)
        return empty_pb2.Empty()

    @_unary("GetNode")
    def GetNode(self, r: pb.GetNodeRequest) -> Any:
        data = self.db.nodes.get((r.tenant_id, r.graph, r.node_id))
        if data is None:
            raise RpcFailure(grpc.StatusCode.NOT_FOUND, "node not found")
        return pb.GetNodeResponse(json=data)

    @_unary("AddEdge")
    def AddEdge(self, r: pb.AddEdgeRequest) -> Any:
        key = (r.tenant_id, r.graph, r.edge_id)
        frm = getattr(r, "from")
        for other, edge in self.db.edges.items():
            if (
                other != key
                and other[:2] == key[:2]
                and (edge.from_id, edge.to_id, edge.label) == (frm, r.to, r.label)
            ):
                raise RpcFailure(
                    grpc.StatusCode.ALREADY_EXISTS, "an edge already holds this triplet"
                )
        normalized = json.dumps(_sort_keys(json.loads(r.json)), separators=(",", ":"))
        self.db.edges[key] = StoredEdge(frm, r.to, r.label, normalized.encode())
        return empty_pb2.Empty()

    @_unary("GetEdge")
    def GetEdge(self, r: pb.GetEdgeRequest) -> Any:
        edge = self.db.edges.get((r.tenant_id, r.graph, r.edge_id))
        if edge is None:
            raise RpcFailure(grpc.StatusCode.NOT_FOUND, "edge not found")
        return pb.GetEdgeResponse(
            to=edge.to_id, label=edge.label, json=edge.json, **{"from": edge.from_id}
        )

    @_unary("DeleteEdge")
    def DeleteEdge(self, r: pb.DeleteEdgeRequest) -> Any:
        self.db.edges.pop((r.tenant_id, r.graph, r.edge_id), None)
        return empty_pb2.Empty()

    def _neighbors(
        self, tenant: str, graph: str, page: pb.PageRequest, pred: Any, other: Any
    ) -> Any:
        found = [
            pb.Neighbor(edge_id=key[2], node_id=other(edge))
            for key, edge in self.db.edges.items()
            if key[:2] == (tenant, graph) and pred(edge)
        ]
        chunk, cursor = _page(found, lambda n: n.edge_id, page)
        return chunk, pb.PageResponse(next_cursor=cursor)

    @_unary("NeighborsOut")
    def NeighborsOut(self, r: pb.NeighborsOutRequest) -> Any:
        frm = getattr(r, "from")
        chunk, page = self._neighbors(
            r.tenant_id,
            r.graph,
            r.page,
            lambda e: e.from_id == frm and e.label == r.label,
            lambda e: e.to_id,
        )
        return pb.NeighborsOutResponse(neighbors=chunk, page=page)

    @_unary("NeighborsIn")
    def NeighborsIn(self, r: pb.NeighborsInRequest) -> Any:
        chunk, page = self._neighbors(
            r.tenant_id,
            r.graph,
            r.page,
            lambda e: e.to_id == r.to and e.label == r.label,
            lambda e: e.from_id,
        )
        return pb.NeighborsInResponse(neighbors=chunk, page=page)

    @_unary("ListGraphs")
    def ListGraphs(self, r: pb.ListGraphsRequest) -> Any:
        graphs = sorted({g for (t, g, _) in self.db.nodes if t == r.tenant_id})
        chunk, cursor = _page(graphs, lambda g: g, r.page)
        return pb.ListGraphsResponse(graphs=chunk, page=pb.PageResponse(next_cursor=cursor))

    @_unary("ListNodes")
    def ListNodes(self, r: pb.ListNodesRequest) -> Any:
        ids = [n for (t, g, n) in self.db.nodes if (t, g) == (r.tenant_id, r.graph)]
        chunk, cursor = _page(ids, lambda n: n, r.page)
        return pb.ListNodesResponse(node_ids=chunk, page=pb.PageResponse(next_cursor=cursor))


class _Files(_Base, rpc.FileServiceServicer):
    async def Upload(self, request_iterator: Any, context: grpc.aio.ServicerContext) -> Any:
        try:
            await self.db.enter("Upload", context)
            messages: List[pb.UploadRequest] = []
            async for message in request_iterator:
                if len(message.chunk) > MAX_CHUNK:
                    raise RpcFailure(grpc.StatusCode.INVALID_ARGUMENT, "chunk exceeds 1 MiB")
                messages.append(message)
            if not messages:
                raise RpcFailure(grpc.StatusCode.INVALID_ARGUMENT, "empty upload stream")
            first = messages[0]
            header = pb.UploadRequest()
            header.CopyFrom(first)
            header.chunk = b""
            self.db.upload_first_messages.append(header)
            self.db.upload_message_sizes.append([len(m.chunk) for m in messages])
            if len(first.checksum) != 32:
                raise RpcFailure(
                    grpc.StatusCode.INVALID_ARGUMENT, "checksum must be 32 bytes (sha256)"
                )
            data = b"".join(m.chunk for m in messages)
            if len(data) != first.size_bytes:
                raise RpcFailure(grpc.StatusCode.INVALID_ARGUMENT, "size_bytes does not match")
            key = (first.tenant_id, first.bucket, first.file_id)
            if not self.db.seen("Upload", first.tenant_id, "/".join(key), first.request_id):
                now = datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z")
                self.db.files[key] = StoredFile(
                    data,
                    first.content_type,
                    bytes(first.checksum),
                    first.created_at or now,
                    first.updated_at or now,
                )
            return empty_pb2.Empty()
        except RpcFailure as failure:
            await _abort(context, failure)

    async def Download(self, request: pb.DownloadRequest, context: grpc.aio.ServicerContext) -> Any:
        try:
            await self.db.enter("Download", context, request)
            stored = self.db.files.get((request.tenant_id, request.bucket, request.file_id))
            if stored is None:
                raise RpcFailure(grpc.StatusCode.NOT_FOUND, "file not found")
        except RpcFailure as failure:
            await _abort(context, failure)
            return
        data = self.db.corrupt_download(stored.data) if self.db.corrupt_download else stored.data
        size = self.db.download_chunk_bytes
        for offset in range(0, len(data), size):
            yield pb.DownloadResponse(chunk=data[offset : offset + size])

    @_unary("Stat")
    def Stat(self, r: pb.StatRequest) -> Any:
        stored = self.db.files.get((r.tenant_id, r.bucket, r.file_id))
        if stored is None:
            raise RpcFailure(grpc.StatusCode.NOT_FOUND, "file not found")
        return pb.StatResponse(
            size_bytes=len(stored.data),
            content_type=stored.content_type,
            checksum=stored.checksum,
            created_at=stored.created_at,
            updated_at=stored.updated_at,
        )

    @_unary("Delete")
    def Delete(self, r: pb.DeleteRequest) -> Any:
        self.db.files.pop((r.tenant_id, r.bucket, r.file_id), None)
        return empty_pb2.Empty()

    @_unary("ListBuckets")
    def ListBuckets(self, r: pb.ListBucketsRequest) -> Any:
        buckets = sorted({b for (t, b, _) in self.db.files if t == r.tenant_id})
        chunk, cursor = _page(buckets, lambda b: b, r.page)
        return pb.ListBucketsResponse(buckets=chunk, page=pb.PageResponse(next_cursor=cursor))

    @_unary("ListFiles")
    def ListFiles(self, r: pb.ListFilesRequest) -> Any:
        ids = [f for (t, b, f) in self.db.files if (t, b) == (r.tenant_id, r.bucket)]
        chunk, cursor = _page(ids, lambda f: f, r.page)
        return pb.ListFilesResponse(file_ids=chunk, page=pb.PageResponse(next_cursor=cursor))


class _Tenants(_Base, rpc.TenantServiceServicer):
    @_unary("ListTenants")
    def ListTenants(self, r: pb.ListTenantsRequest) -> Any:
        tenants = sorted(
            {k[0] for k in self.db.documents}
            | {k[0] for k in self.db.nodes}
            | {k[0] for k in self.db.files}
        )
        chunk, cursor = _page(tenants, lambda t: t, r.page)
        return pb.ListTenantsResponse(tenant_ids=chunk, page=pb.PageResponse(next_cursor=cursor))
