"""GraphService methods: nodes, edges, neighbors, and neighbor hydration."""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional, Set, TypeVar, overload
from uuid import uuid4

from rociadb_sdk._core import CONCURRENT_REQUESTS, _ClientCore, _run_bounded
from rociadb_sdk._pagination import (
    DEFAULT_PAGE_SIZE,
    _next_pagination_cursor,
    _optional_cursor,
    _page_request,
)
from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk.errors import _decode_json, _encode_json
from rociadb_sdk.types import Edge, EdgeInput, Neighbor, NeighborNode, NodeInput, Page, WriteOptions

T = TypeVar("T")
_logger = logging.getLogger("rociadb_sdk")

#: Page size used while walking every neighbor page.
_NEIGHBOR_PAGE_SIZE = 50


def _neighbor_page(response: Any) -> Page[Neighbor]:
    return Page(
        items=[Neighbor(node_id=n.node_id, edge_id=n.edge_id) for n in response.neighbors],
        next_cursor=_optional_cursor(response.page.next_cursor),
    )


def _put_node_request(tenant_id: str, graph: str, node: NodeInput) -> pb.PutNodeRequest:
    return pb.PutNodeRequest(
        tenant_id=tenant_id,
        graph=graph,
        node_id=node.node_id,
        json=_encode_json(node.value, "node json"),
        request_id=node.request_id or f"put_node:{uuid4()}",
    )


def _add_edge_request(tenant_id: str, graph: str, edge: EdgeInput) -> pb.AddEdgeRequest:
    return pb.AddEdgeRequest(
        tenant_id=tenant_id,
        graph=graph,
        edge_id=edge.edge_id,
        to=edge.to_id,
        label=edge.label,
        json=_encode_json(edge.value, "edge json"),
        request_id=edge.request_id or f"add_edge:{uuid4()}",
        **{"from": edge.from_id},
    )


def _group_preserving_order(requests: List[Any], key: Callable[[Any], str]) -> List[List[Any]]:
    groups: Dict[str, List[Any]] = {}
    for request in requests:
        groups.setdefault(key(request), []).append(request)
    return list(groups.values())


class _GraphMixin(_ClientCore):
    @overload
    async def get_node(self, tenant_id: str, graph: str, node_id: str) -> Any: ...
    @overload
    async def get_node(
        self, tenant_id: str, graph: str, node_id: str, *, decoder: Callable[[Any], T]
    ) -> T: ...
    async def get_node(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> Any:
        """Fetch one node's properties and decode them. An unknown node is
        ``NOT_FOUND``."""
        value = await self._get_node(tenant_id, graph, node_id, "failed to load node", "node json")
        return decoder(value) if decoder is not None else value

    @overload
    async def get_edge(self, tenant_id: str, graph: str, edge_id: str) -> Edge[Any]: ...
    @overload
    async def get_edge(
        self, tenant_id: str, graph: str, edge_id: str, *, decoder: Callable[[Any], T]
    ) -> Edge[T]: ...
    async def get_edge(
        self,
        tenant_id: str,
        graph: str,
        edge_id: str,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> Edge[Any]:
        """Fetch one edge: its endpoints, label and decoded properties - the same
        fields `add_edge` takes. An unknown edge is ``NOT_FOUND``."""
        _logger.debug(
            "loading graph edge tenant_id=%r graph=%r edge_id=%r", tenant_id, graph, edge_id
        )
        response = await self._unary(
            "failed to load edge",
            self._graph.GetEdge,
            pb.GetEdgeRequest(tenant_id=tenant_id, graph=graph, edge_id=edge_id),
        )
        value = _decode_json(response.json, "edge json")
        return Edge(
            edge_id=edge_id,
            from_id=getattr(response, "from"),
            to_id=response.to,
            label=response.label,
            value=decoder(value) if decoder is not None else value,
        )

    async def put_node(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        value: Any,
        options: Optional[WriteOptions] = None,
    ) -> None:
        """Create or replace one node, by its complete node id."""
        options = options or WriteOptions()
        _logger.debug(
            "upserting graph node tenant_id=%r graph=%r node_id=%r", tenant_id, graph, node_id
        )
        request = _put_node_request(
            tenant_id, graph, NodeInput(node_id=node_id, value=value, request_id=options.request_id)
        )
        await self._unary("failed to upsert node", self._graph.PutNode, request)

    async def put_nodes(self, tenant_id: str, graph: str, nodes: Iterable[NodeInput]) -> None:
        """Upsert many nodes, at most `CONCURRENT_REQUESTS` RPCs in flight.

        Every payload is encoded before anything is sent. Writes to the same `node_id`
        keep their order (the last one wins); distinct ids run concurrently. **Not
        atomic**: the first failure cancels the calls still in flight and is raised,
        and the writes that landed stay.
        """
        requests = [_put_node_request(tenant_id, graph, node) for node in nodes]
        _logger.debug(
            "upserting graph nodes batch tenant_id=%r graph=%r node_count=%d",
            tenant_id,
            graph,
            len(requests),
        )

        async def worker(group: List[pb.PutNodeRequest]) -> None:
            for request in group:
                await self._unary("failed to upsert node", self._graph.PutNode, request)

        groups = _group_preserving_order(requests, lambda request: request.node_id)
        await _run_bounded(groups, CONCURRENT_REQUESTS, worker)

    async def add_edge(self, tenant_id: str, graph: str, edge: EdgeInput) -> None:
        """Create or replace one directed edge. A ``(from, label, to)`` triplet
        designates at most one edge: a second edge id on a taken triplet fails with
        ``ALREADY_EXISTS``."""
        request = _add_edge_request(tenant_id, graph, edge)
        _logger.debug(
            "upserting graph edge tenant_id=%r graph=%r edge_id=%r from=%r to=%r label=%r",
            tenant_id,
            graph,
            edge.edge_id,
            edge.from_id,
            edge.to_id,
            edge.label,
        )
        await self._unary("failed to add edge", self._graph.AddEdge, request)

    async def add_edges(self, tenant_id: str, graph: str, edges: Iterable[EdgeInput]) -> None:
        """Upsert many edges with the same concurrency, ordering (grouped by `edge_id`)
        and failure rules as `put_nodes`."""
        requests = [_add_edge_request(tenant_id, graph, edge) for edge in edges]
        _logger.debug(
            "upserting graph edges batch tenant_id=%r graph=%r edge_count=%d",
            tenant_id,
            graph,
            len(requests),
        )

        async def worker(group: List[pb.AddEdgeRequest]) -> None:
            for request in group:
                await self._unary("failed to add edge", self._graph.AddEdge, request)

        groups = _group_preserving_order(requests, lambda request: request.edge_id)
        await _run_bounded(groups, CONCURRENT_REQUESTS, worker)

    async def delete_edge(
        self, tenant_id: str, graph: str, edge_id: str, options: Optional[WriteOptions] = None
    ) -> None:
        """Delete one edge. **Idempotent**: deleting an edge that does not exist
        succeeds; use `get_edge` when you need to know whether it was there."""
        options = options or WriteOptions()
        _logger.debug(
            "deleting graph edge tenant_id=%r graph=%r edge_id=%r", tenant_id, graph, edge_id
        )
        await self._unary(
            "failed to delete edge",
            self._graph.DeleteEdge,
            pb.DeleteEdgeRequest(
                tenant_id=tenant_id,
                graph=graph,
                edge_id=edge_id,
                request_id=options.request_id or f"delete_edge:{uuid4()}",
            ),
        )

    async def neighbors_out(
        self,
        tenant_id: str,
        graph: str,
        from_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> Page[Neighbor]:
        """One page of the edges leaving `from_id` with `label`."""
        _logger.debug(
            "listing outgoing neighbors tenant_id=%r graph=%r from=%r label=%r limit=%s cursor=%r",
            tenant_id,
            graph,
            from_id,
            label,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        request = pb.NeighborsOutRequest(
            tenant_id=tenant_id,
            graph=graph,
            label=label,
            page=_page_request(limit, cursor),
            **{"from": from_id},
        )
        response = await self._unary(
            "failed to get outgoing neighbors", self._graph.NeighborsOut, request
        )
        return _neighbor_page(response)

    async def neighbors_in(
        self,
        tenant_id: str,
        graph: str,
        to_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> Page[Neighbor]:
        """One page of the edges arriving at `to_id` with `label`."""
        _logger.debug(
            "listing incoming neighbors tenant_id=%r graph=%r to=%r label=%r limit=%s cursor=%r",
            tenant_id,
            graph,
            to_id,
            label,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to get incoming neighbors",
            self._graph.NeighborsIn,
            pb.NeighborsInRequest(
                tenant_id=tenant_id,
                graph=graph,
                to=to_id,
                label=label,
                page=_page_request(limit, cursor),
            ),
        )
        return _neighbor_page(response)

    async def list_graphs(
        self, tenant_id: str, limit: Optional[int] = None, cursor: Optional[str] = None
    ) -> Page[str]:
        """List the graphs holding at least one node."""
        _logger.debug(
            "listing graphs tenant_id=%r limit=%s cursor=%r",
            tenant_id,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to list graphs",
            self._graph.ListGraphs,
            pb.ListGraphsRequest(tenant_id=tenant_id, page=_page_request(limit, cursor)),
        )
        return Page(
            items=list(response.graphs), next_cursor=_optional_cursor(response.page.next_cursor)
        )

    async def list_nodes(
        self,
        tenant_id: str,
        graph: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> Page[str]:
        """One page of the node ids stored in `graph`."""
        _logger.debug(
            "listing graph nodes tenant_id=%r graph=%r limit=%s cursor=%r",
            tenant_id,
            graph,
            limit or DEFAULT_PAGE_SIZE,
            cursor or "",
        )
        response = await self._unary(
            "failed to list nodes",
            self._graph.ListNodes,
            pb.ListNodesRequest(
                tenant_id=tenant_id, graph=graph, page=_page_request(limit, cursor)
            ),
        )
        return Page(
            items=list(response.node_ids), next_cursor=_optional_cursor(response.page.next_cursor)
        )

    @overload
    async def neighbor_nodes_out(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> Page[NeighborNode[Any]]: ...
    @overload
    async def neighbor_nodes_out(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Callable[[Any], T],
    ) -> Page[NeighborNode[T]]: ...
    async def neighbor_nodes_out(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> Page[NeighborNode[Any]]:
        """One `neighbors_out` page, with each neighbor's node payload fetched
        concurrently (at most ten in flight, order preserved). The work is bounded by
        `limit`, not by the node's degree; the cursor is the one `neighbors_out`
        issued."""
        page = await self.neighbors_out(tenant_id, graph, node_id, label, limit, cursor)
        items = await self._fetch_neighbor_nodes(tenant_id, graph, page.items, decoder)
        return Page(items=items, next_cursor=page.next_cursor)

    @overload
    async def neighbor_nodes_in(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> Page[NeighborNode[Any]]: ...
    @overload
    async def neighbor_nodes_in(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Callable[[Any], T],
    ) -> Page[NeighborNode[T]]: ...
    async def neighbor_nodes_in(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> Page[NeighborNode[Any]]:
        """The incoming counterpart of `neighbor_nodes_out`."""
        page = await self.neighbors_in(tenant_id, graph, node_id, label, limit, cursor)
        items = await self._fetch_neighbor_nodes(tenant_id, graph, page.items, decoder)
        return Page(items=items, next_cursor=page.next_cursor)

    @overload
    async def get_outgoing_neighbor_nodes(
        self, tenant_id: str, graph: str, node_id: str, label: str
    ) -> List[NeighborNode[Any]]: ...
    @overload
    async def get_outgoing_neighbor_nodes(
        self, tenant_id: str, graph: str, node_id: str, label: str, *, decoder: Callable[[Any], T]
    ) -> List[NeighborNode[T]]: ...
    async def get_outgoing_neighbor_nodes(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> List[NeighborNode[Any]]:
        """Walk **every** outgoing-neighbor page, then fetch every neighbor's payload.
        Unbounded: the cost is the node's whole degree. Prefer `neighbor_nodes_out` for
        a node whose degree you do not control."""
        return await self._walk_neighbors("out", tenant_id, graph, node_id, label, decoder)

    @overload
    async def get_incoming_neighbor_nodes(
        self, tenant_id: str, graph: str, node_id: str, label: str
    ) -> List[NeighborNode[Any]]: ...
    @overload
    async def get_incoming_neighbor_nodes(
        self, tenant_id: str, graph: str, node_id: str, label: str, *, decoder: Callable[[Any], T]
    ) -> List[NeighborNode[T]]: ...
    async def get_incoming_neighbor_nodes(
        self,
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        *,
        decoder: Optional[Callable[[Any], Any]] = None,
    ) -> List[NeighborNode[Any]]:
        """The incoming counterpart of `get_outgoing_neighbor_nodes`. Unbounded likewise."""
        return await self._walk_neighbors("in", tenant_id, graph, node_id, label, decoder)

    async def _get_node(
        self, tenant_id: str, graph: str, node_id: str, operation: str, context: str
    ) -> Any:
        _logger.debug(
            "loading graph node tenant_id=%r graph=%r node_id=%r", tenant_id, graph, node_id
        )
        response = await self._unary(
            operation,
            self._graph.GetNode,
            pb.GetNodeRequest(tenant_id=tenant_id, graph=graph, node_id=node_id),
        )
        return _decode_json(response.json, context)

    async def _fetch_neighbor_nodes(
        self,
        tenant_id: str,
        graph: str,
        neighbors: List[Neighbor],
        decoder: Optional[Callable[[Any], Any]],
    ) -> List[NeighborNode[Any]]:
        _logger.debug(
            "loading neighbor nodes tenant_id=%r graph=%r neighbor_count=%d",
            tenant_id,
            graph,
            len(neighbors),
        )

        async def worker(neighbor: Neighbor) -> NeighborNode[Any]:
            value = await self._get_node(
                tenant_id,
                graph,
                neighbor.node_id,
                "failed to get neighbor node",
                "neighbor node json",
            )
            return NeighborNode(
                node_id=neighbor.node_id,
                edge_id=neighbor.edge_id,
                value=decoder(value) if decoder is not None else value,
            )

        return await _run_bounded(neighbors, CONCURRENT_REQUESTS, worker)

    async def _walk_neighbors(
        self,
        direction: Literal["out", "in"],
        tenant_id: str,
        graph: str,
        node_id: str,
        label: str,
        decoder: Optional[Callable[[Any], Any]],
    ) -> List[NeighborNode[Any]]:
        neighbors: List[Neighbor] = []
        seen: Set[str] = set()
        cursor: Optional[str] = None
        while True:
            if cursor is not None:
                seen.add(cursor)
            if direction == "out":
                page = await self.neighbors_out(
                    tenant_id, graph, node_id, label, _NEIGHBOR_PAGE_SIZE, cursor
                )
            else:
                page = await self.neighbors_in(
                    tenant_id, graph, node_id, label, _NEIGHBOR_PAGE_SIZE, cursor
                )
            neighbors.extend(page.items)
            cursor = _next_pagination_cursor(seen, page.next_cursor)
            if cursor is None:
                break
        _logger.debug(
            "walked every neighbor page tenant_id=%r graph=%r node_id=%r label=%r "
            "neighbor_count=%d",
            tenant_id,
            graph,
            node_id,
            label,
            len(neighbors),
        )
        return await self._fetch_neighbor_nodes(tenant_id, graph, neighbors, decoder)
