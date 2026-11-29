"""Internals shared by every service mixin: the one unary helper every RPC goes
through, the streaming helpers, and bounded concurrency."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    Union,
)

import grpc
import grpc.aio

from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk._pb.upstream.v1 import upstream_pb2_grpc as rpc
from rociadb_sdk.auth import TokenManager
from rociadb_sdk.errors import RociaDbError, RociaDbIoError, RociaDbStatusError

_logger = logging.getLogger("rociadb_sdk")

#: Max in-flight calls for batch writes and neighbor fan-outs.
CONCURRENT_REQUESTS = 10

#: How much of the token's lifetime must be left for a streaming call to start without
#: refreshing first. A server validates the bearer token once, when it accepts the
#: call, so this only covers the gap between reading the token and the server checking.
_STREAMING_TOKEN_REFRESH_MARGIN = 5.0

UPLOAD_OPERATION = "failed to upload file"
DOWNLOAD_OPERATION = "failed to start file download"
DOWNLOAD_STREAM_OPERATION = "file download stream failed"

_In = TypeVar("_In")
_Out = TypeVar("_Out")
_Resp = TypeVar("_Resp")


async def _run_bounded(
    items: Sequence[_In], concurrency: int, worker: Callable[[_In], Awaitable[_Out]]
) -> List[_Out]:
    """Run `worker` over `items` with at most `concurrency` in flight, preserving order.
    The first failure cancels every call still pending and is re-raised."""
    if not items:
        return []
    semaphore = asyncio.Semaphore(concurrency)

    async def guarded(item: _In) -> _Out:
        async with semaphore:
            return await worker(item)

    tasks = [asyncio.ensure_future(guarded(item)) for item in items]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _iter_any(
    source: Union[AsyncIterable[_In], Iterable[_In]],
) -> AsyncGenerator[_In, None]:
    """Adapt a sync or async iterable into one async iterator. Closing it closes the
    underlying async iterator too, so an abandoned source is released at once."""
    if isinstance(source, AsyncIterable):
        iterator = source.__aiter__()
        try:
            async for item in iterator:
                yield item
        finally:
            aclose = getattr(iterator, "aclose", None)
            if aclose is not None:
                await aclose()
    else:
        for item in source:
            yield item


class _ClientCore:
    """State and helpers every service mixin relies on."""

    _channel: grpc.aio.Channel
    _host: str
    _documents: rpc.DocumentServiceStub
    _graph: rpc.GraphServiceStub
    _files: rpc.FileServiceStub
    _tenants: rpc.TenantServiceStub
    _request_timeout: Optional[float]
    _max_file_bytes: int
    _token_manager: Optional[TokenManager]

    def _metadata(self) -> Tuple[Tuple[str, str], ...]:
        return self._token_manager.metadata() if self._token_manager is not None else ()

    async def _unary(
        self, operation: str, method: Callable[..., Awaitable[_Resp]], request: Any
    ) -> _Resp:
        """Issue one unary RPC: apply the per-attempt deadline, and on
        ``UNAUTHENTICATED`` refresh the token and retry exactly once. Every unary call
        in the SDK goes through here."""
        try:
            return await method(request, metadata=self._metadata(), timeout=self._request_timeout)
        except grpc.aio.AioRpcError as exc:
            error = RociaDbStatusError(operation, exc)
            replay = await self._refresh_for_replay(operation, error)
            if not replay:
                raise error from exc
        try:
            return await method(request, metadata=self._metadata(), timeout=self._request_timeout)
        except grpc.aio.AioRpcError as exc:
            raise RociaDbStatusError(operation, exc) from exc

    async def _refresh_for_replay(self, operation: str, error: RociaDbError) -> bool:
        """Whether `error` is an ``UNAUTHENTICATED`` to replay once, refreshing the token
        if so. ``False`` when auth is disabled, and when the refresh itself fails (with a
        warning: the original error the caller then sees says nothing about why)."""
        if not error.is_unauthenticated() or self._token_manager is None:
            return False
        _logger.debug(
            "upstream rejected the call as unauthenticated; refreshing the token and "
            "retrying once operation=%r",
            operation,
        )
        try:
            await self._token_manager.refresh_now()
        except RociaDbError as refresh_error:
            _logger.warning(
                "refreshing the auth token after an UNAUTHENTICATED response failed; "
                "returning the original error operation=%r error=%r",
                operation,
                str(refresh_error),
            )
            return False
        return True

    async def _refresh_token_before_stream(self, operation: str) -> None:
        """Refresh before a streaming call when little of the token's lifetime is
        left. Never raises: the cached token may well still be valid."""
        if self._token_manager is None:
            return
        try:
            await self._token_manager.ensure_fresh(_STREAMING_TOKEN_REFRESH_MARGIN)
        except RociaDbError as error:
            _logger.warning(
                "refreshing the auth token before a streaming RPC failed; continuing with "
                "the cached token operation=%r error=%r",
                operation,
                str(error),
            )

    async def _upload_raw(
        self, requests: Union[AsyncIterable[pb.UploadRequest], Iterable[pb.UploadRequest]]
    ) -> None:
        """Drive one ``Upload`` call over `requests`.

        An error raised by `requests` itself (the SDK's re-chunker refusing the source,
        or a caller's raw stream that raised) cancels the call, so nothing is published,
        and is raised ahead of whatever status the server then reports.
        """
        await self._refresh_token_before_stream(UPLOAD_OPERATION)
        call = self._files.Upload(metadata=self._metadata())
        client_error: Optional[RociaDbError] = None
        try:
            async with contextlib.aclosing(_iter_any(requests)) as stream:
                async for request in stream:
                    try:
                        await call.write(request)
                    except (grpc.aio.AioRpcError, asyncio.InvalidStateError):
                        break  # the server ended the call; its status is read below
                else:
                    with _suppress_finished():
                        await call.done_writing()
        except RociaDbError as error:
            client_error = error
        except Exception as error:  # a caller's raw request stream raised
            client_error = RociaDbIoError("the upload request stream", error)
            client_error.__cause__ = error
        if client_error is not None:
            call.cancel()
            raise client_error
        try:
            await call
        except grpc.aio.AioRpcError as exc:
            raise RociaDbStatusError(UPLOAD_OPERATION, exc) from exc

    async def _open_download(self, request: pb.DownloadRequest) -> AsyncGenerator[bytes, None]:
        """Open a ``Download`` stream, replaying the opening call once on
        ``UNAUTHENTICATED`` before any chunk is handed over."""
        await self._refresh_token_before_stream(DOWNLOAD_OPERATION)

        async def attempt() -> Tuple[Any, Any]:
            call = self._files.Download(request, metadata=self._metadata())
            try:
                first = await call.read()
            except grpc.aio.AioRpcError as exc:
                call.cancel()
                raise RociaDbStatusError(DOWNLOAD_OPERATION, exc) from exc
            return call, first

        try:
            call, first = await attempt()
        except RociaDbStatusError as error:
            if not await self._refresh_for_replay(DOWNLOAD_OPERATION, error):
                raise
            call, first = await attempt()
        return _download_chunks(call, first)


async def _download_chunks(call: Any, first: Any) -> AsyncGenerator[bytes, None]:
    try:
        message = first
        while message is not grpc.aio.EOF:
            yield message.chunk
            try:
                message = await call.read()
            except grpc.aio.AioRpcError as exc:
                raise RociaDbStatusError(DOWNLOAD_STREAM_OPERATION, exc) from exc
    finally:
        call.cancel()


class _suppress_finished:
    """Ignore the errors `done_writing` raises once the server has ended the call."""

    def __enter__(self) -> None:
        return None

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return exc_type is not None and issubclass(
            exc_type, (grpc.aio.AioRpcError, asyncio.InvalidStateError)
        )
