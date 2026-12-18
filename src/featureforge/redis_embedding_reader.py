"""Redis reader of the embedding serving core (ADR-027, ADR-028)."""

from collections.abc import Sequence
from typing import Any, cast

from redis import Redis
from redis.asyncio import Redis as AsyncRedis

from featureforge.embedding_serving import EmbeddingRead
from featureforge.serving_reader import DEFAULT_NAMESPACE, ProtocolError
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingDecoder
from featureforge.streaming.store_common import check_text


class RedisEmbeddingReader:
    """Read the vectors of a request with one MGET over the keys of all pairs.

    The keys are those of RedisEmbeddingStore with the same namespace. A payload that
    does not decode, or that belongs to another entity, fails only its own read. With an
    asynchronous client the read runs on the event loop. The caller owns the clients and
    sets their socket timeouts.
    """

    def __init__(
        self,
        client: Redis,
        specs: Sequence[EmbeddingSpec],
        *,
        namespace: str = DEFAULT_NAMESPACE,
        async_client: AsyncRedis | None = None,
    ) -> None:
        check_text(namespace, "namespace")
        self._client = client
        self._async_client = async_client
        self._namespace = namespace
        self._decoders = {(spec.name, spec.version): EmbeddingDecoder(spec) for spec in specs}

    def ping(self) -> bool:
        return bool(self._client.ping())

    @property
    def has_async(self) -> bool:
        return self._async_client is not None

    def _key(self, spec: EmbeddingSpec, value: str) -> str:
        check_text(value, "entity_value")
        return f"{self._namespace}:v{spec.version}:{spec.name}:{value}"

    def _keys(self, plan: Sequence[tuple[EmbeddingSpec, str]]) -> list[str]:
        return [self._key(spec, value) for spec, value in plan]

    def _decode(self, spec: EmbeddingSpec, value: str, payload: Any) -> EmbeddingRead:
        if payload is None:
            return EmbeddingRead()
        try:
            record = self._decoders[(spec.name, spec.version)].parse(payload)
            if record.entity_value != value:
                raise ValueError("stored embedding entity does not match requested entity")
            return EmbeddingRead(record=record)
        except (ValueError, TypeError) as error:
            return EmbeddingRead(error_type=type(error).__name__)

    def _decode_all(
        self, payloads: list[Any], plan: Sequence[tuple[EmbeddingSpec, str]]
    ) -> list[EmbeddingRead]:
        if len(payloads) != len(plan):
            raise ProtocolError("backend answered with a different number of values")
        return [
            self._decode(spec, value, payload)
            for payload, (spec, value) in zip(payloads, plan, strict=True)
        ]

    def fetch(self, plan: Sequence[tuple[EmbeddingSpec, str]]) -> list[EmbeddingRead]:
        payloads = list(cast("list[Any]", self._client.mget(self._keys(plan))))
        return self._decode_all(payloads, plan)

    async def fetch_async(self, plan: Sequence[tuple[EmbeddingSpec, str]]) -> list[EmbeddingRead]:
        if self._async_client is None:
            raise RuntimeError("this reader has no asynchronous client")
        payloads = list(cast("list[Any]", await self._async_client.mget(self._keys(plan))))
        return self._decode_all(payloads, plan)
