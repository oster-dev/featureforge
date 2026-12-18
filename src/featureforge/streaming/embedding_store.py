"""Guarded Redis writes for embedding specs (ADR-025)."""

from typing import cast

from redis import Redis
from redis.exceptions import WatchError

from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.count_vector import WriteOutcome
from featureforge.streaming.contracts.embedding_record import EmbeddingDecoder, EmbeddingRecord
from featureforge.streaming.contracts.embedding_update import decide_embedding_update
from featureforge.streaming.store_common import check_text

MAX_ATTEMPTS = 16


class RedisEmbeddingStore:
    """Store the latest embedding of one spec per entity.

    A newer observation time replaces an older one, in any arrival order. Writes
    are guarded with WATCH/MULTI and retried at most 16 times. The Redis expiry
    comes from online.ttl, runs from the last accepted write and is not extended
    by unchanged or stale deliveries. The caller owns the Redis connection.
    """

    def __init__(
        self, client: Redis, spec: EmbeddingSpec, *, key_prefix: str | None = None
    ) -> None:
        if spec.online.store != "redis":
            raise ValueError(f"spec {spec.name} targets {spec.online.store}, not redis")
        prefix = (
            f"featureforge-stream:online:v{spec.version}:{spec.name}"
            if key_prefix is None
            else key_prefix
        )
        check_text(prefix, "key_prefix")

        self._client = client
        self._spec = spec
        self._decoder = EmbeddingDecoder(spec)
        self._key_prefix = prefix
        self._ttl_seconds = int(spec.online.ttl.total_seconds())

    def key_for(self, entity_value: str) -> str:
        """Return the Redis key used for this entity."""
        check_text(entity_value, "entity_value")
        return f"{self._key_prefix}:{entity_value}"

    def _decode(self, payload: str | bytes, *, entity_value: str) -> EmbeddingRecord:
        record = self._decoder.parse(payload)
        if record.entity_value != entity_value:
            raise ValueError("stored embedding entity does not match requested entity")
        return record

    def read(self, entity_value: str) -> EmbeddingRecord | None:
        """Read a validated record, or return None when no key exists."""
        payload = cast("str | bytes | None", self._client.get(self.key_for(entity_value)))
        if payload is None:
            return None
        return self._decode(payload, entity_value=entity_value)

    def write(self, record: EmbeddingRecord) -> WriteOutcome:
        """Validate the record against the spec, then apply the ordering rule.

        Connection errors, conflicts and exhausted retries propagate.
        """
        payload = record.to_json()
        incoming = self._decoder.parse(payload)
        key = self.key_for(incoming.entity_value)

        for _ in range(MAX_ATTEMPTS):
            with self._client.pipeline() as pipeline:
                try:
                    pipeline.watch(key)
                    stored_payload = cast("str | bytes | None", pipeline.get(key))
                    stored = (
                        self._decode(stored_payload, entity_value=incoming.entity_value)
                        if stored_payload is not None
                        else None
                    )
                    outcome = decide_embedding_update(stored, incoming)
                    if outcome != "written":
                        pipeline.unwatch()
                        return outcome

                    pipeline.multi()
                    pipeline.set(key, payload, ex=self._ttl_seconds)
                    pipeline.execute()
                    return "written"
                except WatchError:
                    continue

        raise WatchError(
            f"Embedding write aborted after {MAX_ATTEMPTS} concurrent modification retries"
        )
