"""HTTP layer of the feature serving service (ADR-016)."""

import argparse
import asyncio
import gc
import logging
import time
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

from anyio import CapacityLimiter, to_thread
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import BaseModel, ConfigDict, Field
from redis import Redis
from redis.asyncio import Redis as AsyncRedis

from featureforge.embedding_index import MAX_K
from featureforge.embedding_search import (
    DEFAULT_MAX_VECTORS,
    EmbeddingSearch,
    SearchRequestError,
)
from featureforge.embedding_serving import EmbeddingRef, EmbeddingServer
from featureforge.error_log import log_failure
from featureforge.feature_service import (
    FailPolicyError,
    FeatureRef,
    FeatureServer,
    RequestError,
)
from featureforge.observed_pool import ObservedPool, PoolObserver
from featureforge.request_limits import (
    DEFAULT_MAX_BODY_BYTES,
    BodyLimitMiddleware,
    ErrorCountMiddleware,
)
from featureforge.service_metrics import ServiceMetrics, watch_event_loop_lag
from featureforge.spec.loader import load_spec
from featureforge.spec.model import FeatureSpec

_LOG = logging.getLogger(__name__)

# Worker threads of each kind of blocking work, so that one kind cannot take the threads of
# another. The probes and /metrics must still answer when the lookups or searches queue.
LOOKUP_THREADS = 40
SEARCH_THREADS = 4
SEARCH_QUEUE = 32
READINESS_THREADS = 2
MAX_NAME_LENGTH = 256
MAX_VECTOR_LENGTH = 65_536
MAX_VALIDATION_ERRORS = 10


def _printable(text: str) -> str:
    """Make a text safe for a JSON answer. A lone surrogate cannot be encoded."""
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


class _Body(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FeatureRefBody(_Body):
    name: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    version: int | None = Field(default=None, ge=1)


class LookupBody(_Body):
    features: list[FeatureRefBody]
    entities: list[dict[str, str]]
    reference_time: datetime | None = None


class EmbeddingRefBody(_Body):
    name: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    version: int | None = Field(default=None, ge=1)


class EmbeddingLookupBody(_Body):
    embeddings: list[EmbeddingRefBody]
    entities: list[dict[str, str]]
    reference_time: datetime | None = None


class SearchQueryBody(_Body):
    vector: list[float] | None = Field(default=None, max_length=MAX_VECTOR_LENGTH)
    entity: dict[str, str] | None = None


class EmbeddingSearchBody(_Body):
    embedding: EmbeddingRefBody
    query: SearchQueryBody
    k: int = Field(default=10, ge=1, le=MAX_K)
    metric: str = "cosine"
    reference_time: datetime | None = None


def create_app(
    server: FeatureServer,
    metrics: ServiceMetrics | None = None,
    *,
    embeddings: EmbeddingServer | None = None,
    embedding_search: EmbeddingSearch | None = None,
    max_body_bytes: int = DEFAULT_MAX_BODY_BYTES,
) -> FastAPI:
    service_metrics = metrics if metrics is not None else ServiceMetrics()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        watcher = asyncio.create_task(watch_event_loop_lag(service_metrics))
        try:
            yield
        finally:
            watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher

    app = FastAPI(title="FeatureForge feature serving", version="1", lifespan=lifespan)
    app.add_middleware(BodyLimitMiddleware, max_bytes=max_body_bytes)
    app.add_middleware(ErrorCountMiddleware, on_error=service_metrics.record_internal_error)
    lookup_threads = CapacityLimiter(LOOKUP_THREADS)
    search_threads = CapacityLimiter(SEARCH_THREADS)
    readiness_threads = CapacityLimiter(READINESS_THREADS)

    @app.exception_handler(RequestValidationError)
    async def invalid_body(_: Request, error: RequestValidationError) -> JSONResponse:
        # without the input, which would send a large body back to its sender
        detail = [
            {
                "type": item["type"],
                "loc": [
                    _printable(part[:MAX_NAME_LENGTH]) if isinstance(part, str) else part
                    for part in item["loc"]
                ],
                "msg": _printable(item["msg"]),
            }
            for item in error.errors()[:MAX_VALIDATION_ERRORS]
        ]
        return JSONResponse({"detail": detail}, status_code=422)

    async def in_lookup_thread(
        deadline_seconds: float | None, lookup: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> Any:
        # A request that waited for a thread past its deadline does not read any more.
        start_before = None if deadline_seconds is None else time.perf_counter() + deadline_seconds
        return await to_thread.run_sync(
            partial(lookup, *args, start_before=start_before, **kwargs), limiter=lookup_threads
        )

    # async, so that the probes and the scrape never wait for a worker thread
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "alive"}

    def stores_answer() -> bool:
        try:
            return server.ping() and (embeddings is None or embeddings.ping())
        except Exception as error:
            log_failure(_LOG, "readiness check", error)
            return False

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        ready = await to_thread.run_sync(stores_answer, limiter=readiness_threads)
        return JSONResponse(
            {"status": "ready" if ready else "not_ready"},
            status_code=200 if ready else 503,
        )

    @app.get("/metrics", include_in_schema=False)
    async def metrics_endpoint() -> Response:
        return Response(service_metrics.render(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v1/features/lookup")
    async def lookup(body: LookupBody) -> JSONResponse:
        refs = [FeatureRef(ref.name, ref.version) for ref in body.features]
        try:
            if server.supports_async:
                result = await server.lookup_async(
                    refs, body.entities, reference_time=body.reference_time
                )
            else:
                result = await in_lookup_thread(
                    server.deadline_seconds,
                    server.lookup,
                    refs,
                    body.entities,
                    reference_time=body.reference_time,
                )
        except RequestError as error:
            service_metrics.record_rejected("request_error")
            return JSONResponse({"detail": _printable(str(error))}, status_code=422)
        except FailPolicyError as error:
            service_metrics.record_failed_lookup(error.entries, error.elapsed_ms)
            return JSONResponse(
                {"detail": str(error), "features": list(error.features)},
                status_code=503,
            )
        service_metrics.record_lookup(result.entries, result.elapsed_ms)
        return JSONResponse(result.to_dict())

    if embeddings is not None:
        embedding_server = embeddings

        @app.post("/v1/embeddings/lookup")
        async def embedding_lookup(body: EmbeddingLookupBody) -> JSONResponse:
            refs = [EmbeddingRef(ref.name, ref.version) for ref in body.embeddings]
            try:
                if embedding_server.supports_async:
                    result = await embedding_server.lookup_async(
                        refs, body.entities, reference_time=body.reference_time
                    )
                else:
                    result = await in_lookup_thread(
                        embedding_server.deadline_seconds,
                        embedding_server.lookup,
                        refs,
                        body.entities,
                        reference_time=body.reference_time,
                    )
            except RequestError as error:
                service_metrics.record_embedding_rejected("request_error")
                return JSONResponse({"detail": _printable(str(error))}, status_code=422)
            service_metrics.record_embedding_lookup(result.entries, result.elapsed_ms)
            return JSONResponse(result.to_dict())

    if embedding_search is not None:
        searcher = embedding_search

        @app.post("/v1/embeddings/search")
        async def embedding_search_endpoint(body: EmbeddingSearchBody) -> JSONResponse:
            ref = EmbeddingRef(body.embedding.name, body.embedding.version)
            if search_threads.statistics().tasks_waiting >= SEARCH_QUEUE:
                service_metrics.record_embedding_search_rejected("overload")
                return JSONResponse({"detail": "too many searches at once"}, status_code=503)
            try:
                found = await to_thread.run_sync(
                    partial(
                        searcher.search,
                        ref,
                        vector=body.query.vector,
                        entity=body.query.entity,
                        k=body.k,
                        metric=body.metric,
                        reference_time=body.reference_time,
                    ),
                    limiter=search_threads,
                )
            except SearchRequestError as error:
                service_metrics.record_embedding_search_rejected()
                return JSONResponse({"detail": _printable(str(error))}, status_code=422)
            service_metrics.record_embedding_search(found.elapsed_ms)
            return JSONResponse(found.to_dict())

    return app


def build_server(
    specs_dir: Path,
    redis_url: str,
    budget_ms: float,
    *,
    observer: PoolObserver | None = None,
    deadline_ms: float | None = None,
) -> FeatureServer:
    from featureforge.redis_serving_reader import RedisServingReader

    timeout = budget_ms / 1000
    client = Redis.from_url(redis_url, socket_timeout=timeout, socket_connect_timeout=timeout)
    specs = [load_spec(path) for path in sorted(specs_dir.glob("*.yaml"))]
    # Same limit as the 40 worker threads of the synchronous path. A request waits for a
    # free connection like it waited for a thread, and the socket timeout is the budget. The
    # deadline of the server ends that wait, which the pool itself does not limit.
    pool = ObservedPool.from_url(
        redis_url,
        max_connections=40,
        timeout=None,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
    )
    pool.observer = observer
    reader = RedisServingReader(client, specs, async_client=AsyncRedis(connection_pool=pool))
    deadline = budget_ms if deadline_ms is None else deadline_ms
    return FeatureServer(reader, specs, deadline_seconds=deadline / 1000)


def build_cassandra_server(
    specs: Sequence[FeatureSpec], session: object, budget_ms: float, *, keyspace: str
) -> FeatureServer:
    """Build a server that reads from Cassandra. The caller owns the session."""
    from featureforge.cassandra_serving_reader import CassandraServingReader

    reader = CassandraServingReader(session, specs, keyspace=keyspace, timeout=budget_ms / 1000)
    return FeatureServer(reader, specs, deadline_seconds=budget_ms / 1000)


def freeze_startup_heap() -> None:
    """Keep the objects of the start out of every later full garbage collection.

    A full collection visits every tracked object. In the overload drill it took 21 ms on
    average, 76 of 1145 took more than 25 ms, and a pause of about 50 ms times out the
    reads of all held connections at once.
    """
    gc.collect()
    gc.freeze()


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="featureforge-serve", description="Serve spec features.")
    parser.add_argument("--specs-dir", type=Path, default=Path("feature_repo/specs"))
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--cassandra-host", default="127.0.0.1")
    parser.add_argument("--cassandra-port", type=int, default=9042)
    parser.add_argument("--cassandra-keyspace", default="featureforge")
    parser.add_argument("--cassandra-local-dc", default="datacenter1")
    parser.add_argument(
        "--embeddings-dir",
        type=Path,
        default=None,
        help=(
            "Serve the embedding specs of this directory at /v1/embeddings/lookup, "
            "from the online store of the features (Redis or Cassandra)."
        ),
    )
    parser.add_argument(
        "--redis-pool-size",
        type=int,
        default=None,
        help="Connections of the embedding endpoint to Redis (default 40).",
    )
    parser.add_argument(
        "--embeddings-index",
        action="store_true",
        help=(
            "Load the vectors of the embedding specs into memory at the start and serve "
            "/v1/embeddings/search (needs --embeddings-dir)."
        ),
    )
    parser.add_argument(
        "--index-max-vectors",
        type=int,
        default=DEFAULT_MAX_VECTORS,
        help="Stop the start when an embedding holds more vectors in Redis (default 1,000,000).",
    )
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument(
        "--deadline-ms",
        type=float,
        default=None,
        help=(
            "Time a Redis lookup may take with the wait for a connection included "
            "(default: the budget)."
        ),
    )
    parser.add_argument(
        "--max-body-bytes",
        type=int,
        default=DEFAULT_MAX_BODY_BYTES,
        help="Answer 413 to a larger request body (default 1048576).",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--quiet", action="store_true", help="No access log.")
    args = parser.parse_args(argv)
    if args.redis_pool_size is not None and args.redis_pool_size < 1:
        parser.error("--redis-pool-size must be at least 1")
    if args.max_body_bytes < 1:
        parser.error("--max-body-bytes must be at least 1")
    if args.deadline_ms is not None and args.deadline_ms <= 0:
        parser.error("--deadline-ms must be positive")
    if args.index_max_vectors < 1:
        parser.error("--index-max-vectors must be at least 1")
    if args.embeddings_index and args.embeddings_dir is None:
        parser.error("--embeddings-index needs --embeddings-dir")

    import uvicorn

    specs = [load_spec(path) for path in sorted(args.specs_dir.glob("*.yaml"))]
    backends = sorted({str(spec.online.store) for spec in specs})
    if len(backends) != 1:
        parser.error(f"the specs must name one online store, found: {', '.join(backends)}")

    metrics = ServiceMetrics(backends[0])
    metrics.observe_gc()

    def serve(
        server: FeatureServer,
        embeddings: EmbeddingServer | None = None,
        search: EmbeddingSearch | None = None,
    ) -> None:
        app = create_app(
            server,
            metrics,
            embeddings=embeddings,
            embedding_search=search,
            max_body_bytes=args.max_body_bytes,
        )
        freeze_startup_heap()
        uvicorn.run(
            app,
            host=args.host,
            port=args.port,
            log_level="warning" if args.quiet else "info",
            access_log=not args.quiet,
        )

    if args.embeddings_index and backends[0] != "redis":
        parser.error("--embeddings-index loads the vectors from Redis only")

    if backends[0] == "cassandra":
        from cassandra.query import tuple_factory

        from featureforge.streaming.cassandra_connection import open_session

        with open_session(
            args.cassandra_host,
            args.cassandra_port,
            local_dc=args.cassandra_local_dc,
            row_factory=tuple_factory,
        ) as session:
            embeddings = None
            if args.embeddings_dir is not None:
                from featureforge.embedding_service import build_cassandra_embedding_server

                embeddings = build_cassandra_embedding_server(
                    args.embeddings_dir,
                    session,
                    args.budget_ms,
                    keyspace=args.cassandra_keyspace,
                )
            serve(
                build_cassandra_server(
                    specs, session, args.budget_ms, keyspace=args.cassandra_keyspace
                ),
                embeddings,
            )
    elif backends[0] == "redis":
        embeddings = None
        if args.embeddings_dir is not None:
            from featureforge.embedding_service import build_embedding_server

            embeddings = build_embedding_server(
                args.embeddings_dir,
                args.redis_url,
                args.budget_ms,
                pool_size=args.redis_pool_size,
                deadline_ms=args.deadline_ms,
                observer=metrics.pool_observer("embeddings"),
            )
        server = build_server(
            args.specs_dir,
            args.redis_url,
            args.budget_ms,
            observer=metrics.pool_observer("features"),
            deadline_ms=args.deadline_ms,
        )
        search = None
        if args.embeddings_index:
            from featureforge.embedding_search import build_embedding_search

            search = build_embedding_search(
                args.embeddings_dir,
                args.redis_url,
                max_vectors=args.index_max_vectors,
                on_loaded=metrics.set_embedding_index,
            )
        serve(server, embeddings, search)
    else:
        parser.error(f"unsupported online store: {backends[0]}")


if __name__ == "__main__":
    main()
