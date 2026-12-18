"""Redis reader of the embedding serving core (ADR-027)."""

from collections.abc import Sequence
from typing import Any, cast

from redis import Redis

from featureforge.embedding_serving import EmbeddingRead
from featureforge.serving_reader import DEFAULT_NAMESPACE, ProtocolError
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingDecoder
from featureforge.streaming.store_common import check_text


class RedisEmbeddingReader:
    """Read the vectors of a request with one MGET over the keys of all pairs.

    The keys are those of RedisEmbeddingStore with the same namespace. A payload that
    does not decode, or that belongs to another entity, fails only its own read. The
    caller owns the Redis client and sets its socket timeouts.
    """

    def __init__(
        self,
        client: Redis,
        specs: Sequence[EmbeddingSpec],
        *,
        namespace: str = DEFAULT_NAMESPACE,
    ) -> None:
        check_text(namespace, "namespace")
        self._client = client
        self._namespace = namespace
        self._decoders = {(spec.name, spec.version): EmbeddingDecoder(spec) for spec in specs}

    def ping(self) -> bool:
        return bool(self._client.ping())

    def _key(self, spec: EmbeddingSpec, value: str) -> str:
        check_text(value, "entity_value")
        return f"{self._namespace}:v{spec.version}:{spec.name}:{value}"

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

    def fetch(self, plan: Sequence[tuple[EmbeddingSpec, str]]) -> list[EmbeddingRead]:
        keys = [self._key(spec, value) for spec, value in plan]
        payloads = list(cast("list[Any]", self._client.mget(keys)))
        if len(payloads) != len(plan):
            raise ProtocolError("backend answered with a different number of values")
        return [
            self._decode(spec, value, payload)
            for payload, (spec, value) in zip(payloads, plan, strict=True)
        ]
