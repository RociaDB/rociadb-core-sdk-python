"""DocumentService methods: write, read, delete, list, search and query documents."""

from __future__ import annotations

import logging
from typing import Any, Callable, List, Optional, Sequence, TypeVar, overload
from uuid import uuid4

from rociadb_sdk._core import _ClientCore
from rociadb_sdk._pagination import DEFAULT_PAGE_SIZE, _optional_cursor, _page_request
from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk.errors import RociaDbDecodeError, _decode_json, _encode_json
from rociadb_sdk.types import (
    CollectionInfo,
    DocumentPage,
    DocumentQueryFilter,
    DocumentQueryOperator,
    DocumentQuerySort,
    DocumentQuerySortDirection,
    DocumentWriteOptions,
    Page,
    WriteOptions,
)

T = TypeVar("T")
_logger = logging.getLogger("rociadb_sdk")

_QUERY_OPERATOR_TO_PROTO = {
    DocumentQueryOperator.EQ: pb.QUERY_OPERATOR_EQ,
    DocumentQueryOperator.IN: pb.QUERY_OPERATOR_IN,
    DocumentQueryOperator.CONTAINS: pb.QUERY_OPERATOR_CONTAINS,
}
_SORT_DIRECTION_TO_PROTO = {
    DocumentQuerySortDirection.ASC: pb.SORT_DIRECTION_ASC,
    DocumentQuerySortDirection.DESC: pb.SORT_DIRECTION_DESC,
}


def _decode_document_page(
    response: Any, context: str, decoder: Optional[Callable[[Any], Any]]
) -> DocumentPage[Any]:
    """Decode a page's items (an error names the item's index), cursor, total and ids,
    which must pair one-to-one with the items or be empty (a pre-1.0.0 server)."""
    ids: List[str] = list(response.ids)
    if ids and len(ids) != len(response.json):
        raise RociaDbDecodeError(
            context, f"the server returned {len(ids)} ids for {len(response.json)} documents"
        )
    items: List[Any] = []
    for index, data in enumerate(response.json):
        try:
            items.append(_decode_json(data, context))
        except RociaDbDecodeError as exc:
            raise RociaDbDecodeError(context, f"item {index}: {exc.__cause__}") from exc.__cause__
    if decoder is not None:
        items = [decoder(item) for item in items]
    return DocumentPage(
        items=items,
        next_cursor=_optional_cursor(response.page.next_cursor),
        total_count=response.total_count,
        ids=ids,
    )


class _DocumentMixin(_ClientCore):
    async def put_document(
        self,
        tenant_id: str,
        collection: str,
        document_id: str,
        value: Any,
        options: Optional[DocumentWriteOptions] = None,
    ) -> None:
        """Create or replace one document - a **complete replacement**, not a merge:
        fields the stored version has and `value` lacks are deleted.

        With ``options.node_binding``, also upserts the graph node
        ``"{label}:{document_id}"`` carrying ``{"collection": .., "id": ..}``. The two
        writes are **not atomic**: the document is written first, so a failed node
        write leaves it without its binding. Both share one idempotency key, so
        replaying the whole call is safe.
        """
        options = options or DocumentWriteOptions()
        request_id = options.request_id or f"put_document:{collection}:{uuid4()}"
        binding = options.node_binding
        # Both payloads are encoded before anything is sent.
        node_request = (
            pb.PutNodeRequest(
                tenant_id=tenant_id,
                graph=binding.graph,
                node_id=f"{binding.label}:{document_id}",
                json=_encode_json({"collection": collection, "id": document_id}, "node json"),
                request_id=request_id,
            )
            if binding is not None
            else None
        )
        request = pb.PutDocRequest(
            tenant_id=tenant_id,
            collection=collection,
            id=document_id,
            json=_encode_json(value, "document json"),
            request_id=request_id,
        )
        _logger.debug(
            "upserting document tenant_id=%r collection=%r document_id=%r has_node_binding=%s",
            tenant_id,
            collection,
            document_id,
            binding is not None,
        )
        await self._unary("failed to upsert document", self._documents.PutDoc, request)
        if node_request is not None:
            _logger.debug(
                "upserting graph node binding for document tenant_id=%r graph=%r node_id=%r",
                tenant_id,
                node_request.graph,
                node_request.node_id,
            )
            await self._unary(
                "failed to upsert graph node binding", self._graph.PutNode, node_request
            )

    @overload
    async def get_document(self, tenant_id: str, collection: str, document_id: str) -> Any: ...
    @overload
    async def get_document(
        self, tenant_id: str, collection: str, document_id: str, *, decoder: Callable[[Any], T]
    ) -> T: ...
    async def get_document(
        self,
        tenant_id: str,
        collection: str,
        document_id: str,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> Any:
        """Fetch one document and decode its JSON (then `decoder`, when given). An
        unknown id is ``NOT_FOUND``."""
        _logger.debug(
            "loading document tenant_id=%r collection=%r document_id=%r",
            tenant_id,
            collection,
            document_id,
        )
        response = await self._unary(
            "failed to load document",
            self._documents.GetDoc,
            pb.GetDocRequest(tenant_id=tenant_id, collection=collection, id=document_id),
        )
        value = _decode_json(response.json, "document")
        return decoder(value) if decoder is not None else value

    async def delete_document(
        self,
        tenant_id: str,
        collection: str,
        document_id: str,
        options: Optional[WriteOptions] = None,
    ) -> None:
        """Delete one document. **Idempotent**: deleting a document that does not
        exist succeeds, so a wrong id is not reported - read it first when that
        matters."""
        options = options or WriteOptions()
        _logger.debug(
            "deleting document tenant_id=%r collection=%r document_id=%r",
            tenant_id,
            collection,
            document_id,
        )
        await self._unary(
            "failed to delete document",
            self._documents.DeleteDoc,
            pb.DeleteDocRequest(
                tenant_id=tenant_id,
                collection=collection,
                id=document_id,
                request_id=options.request_id or f"delete_document:{collection}:{uuid4()}",
            ),
        )

    @overload
    async def list_documents(
        self,
        tenant_id: str,
        collection: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> DocumentPage[Any]: ...
    @overload
    async def list_documents(
        self,
        tenant_id: str,
        collection: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Callable[[Any], T],
    ) -> DocumentPage[T]: ...
    async def list_documents(
        self,
        tenant_id: str,
        collection: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> DocumentPage[Any]:
        """One page of every document in `collection` (``ListDoc``). Its
        `total_count` is free."""
        _logger.debug(
            "listing documents tenant_id=%r collection=%r limit=%s cursor=%r",
            tenant_id,
            collection,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to list documents",
            self._documents.ListDoc,
            pb.ListDocRequest(
                tenant_id=tenant_id, collection=collection, page=_page_request(limit, cursor)
            ),
        )
        return _decode_document_page(response, "listed documents", decoder)

    @overload
    async def search_documents(
        self,
        tenant_id: str,
        collection: str,
        search_field: str,
        value: Any,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> DocumentPage[Any]: ...
    @overload
    async def search_documents(
        self,
        tenant_id: str,
        collection: str,
        search_field: str,
        value: Any,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Callable[[Any], T],
    ) -> DocumentPage[T]: ...
    async def search_documents(
        self,
        tenant_id: str,
        collection: str,
        search_field: str,
        value: Any,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> DocumentPage[Any]:
        """Find documents whose `search_field` equals `value`, serialized to JSON
        (``FindByField``). Its `total_count` counts the matching index entries."""
        _logger.debug(
            "searching documents by field tenant_id=%r collection=%r search_field=%r "
            "limit=%s cursor=%r",
            tenant_id,
            collection,
            search_field,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to search documents",
            self._documents.FindByField,
            pb.FindByFieldRequest(
                tenant_id=tenant_id,
                collection=collection,
                field=search_field,
                value_json=_encode_json(value, "search value"),
                page=_page_request(limit, cursor),
            ),
        )
        return _decode_document_page(response, "search results", decoder)

    @overload
    async def query_documents(
        self,
        tenant_id: str,
        collection: str,
        filters: Sequence[DocumentQueryFilter],
        sort: Sequence[DocumentQuerySort],
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> DocumentPage[Any]: ...
    @overload
    async def query_documents(
        self,
        tenant_id: str,
        collection: str,
        filters: Sequence[DocumentQueryFilter],
        sort: Sequence[DocumentQuerySort],
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Callable[[Any], T],
    ) -> DocumentPage[T]: ...
    async def query_documents(
        self,
        tenant_id: str,
        collection: str,
        filters: Sequence[DocumentQueryFilter],
        sort: Sequence[DocumentQuerySort],
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> DocumentPage[Any]:
        """Run a paginated multi-filter query (``QueryDoc``): filters combine with AND,
        sort levels apply in order. Its `total_count` is **expensive** - the server
        filters the whole candidate set to know it - so never loop on it for a count."""
        _logger.debug(
            "querying documents tenant_id=%r collection=%r filter_count=%d sort_count=%d "
            "limit=%s cursor=%r",
            tenant_id,
            collection,
            len(filters),
            len(sort),
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        request = pb.QueryDocRequest(
            tenant_id=tenant_id,
            collection=collection,
            filters=[
                pb.QueryFilter(
                    field=item.field,
                    operator=_QUERY_OPERATOR_TO_PROTO[DocumentQueryOperator(item.operator)],
                    values_json=[_encode_json(v, "query filter value") for v in item.values],
                )
                for item in filters
            ],
            sort=[
                pb.QuerySort(
                    field=item.field,
                    direction=_SORT_DIRECTION_TO_PROTO[DocumentQuerySortDirection(item.direction)],
                )
                for item in sort
            ],
            page=_page_request(limit, cursor),
        )
        response = await self._unary("failed to query documents", self._documents.QueryDoc, request)
        return _decode_document_page(response, "queried documents", decoder)

    async def list_collections(
        self, tenant_id: str, limit: Optional[int] = None, cursor: Optional[str] = None
    ) -> Page[CollectionInfo]:
        """List the collections holding at least one document, each with its count."""
        _logger.debug(
            "listing collections tenant_id=%r limit=%s cursor=%r",
            tenant_id,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to list collections",
            self._documents.ListCollections,
            pb.ListCollectionsRequest(tenant_id=tenant_id, page=_page_request(limit, cursor)),
        )
        return Page(
            items=[
                CollectionInfo(collection=i.collection, count=i.count) for i in response.collections
            ],
            next_cursor=_optional_cursor(response.page.next_cursor),
        )
