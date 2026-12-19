"""The embedding producer without Kafka (ADR-030)."""

import json
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest

pytest.importorskip("confluent_kafka")

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming import produce_embedding as module
from featureforge.streaming.contracts.embedding_record import (
    EmbeddingRecord,
    parse_embedding_record,
)

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
SPEC = load_embedding_spec(SPEC_PATH)
DIM = SPEC.embedding.dim
END = datetime(2026, 1, 2, 12, tzinfo=UTC)
STEP = timedelta(minutes=1)


def generate(**overrides):
    values = {"entities": 5, "updates": 3, "seed": 7, "end": END, "step": STEP}
    values.update(overrides)
    return list(module.generate_records(SPEC, **values))


class FakeProducer:
    def __init__(self, *, fail_with=None, buffer_errors=0, undelivered=0):
        self.fail_with = fail_with
        self.buffer_errors = buffer_errors
        self.undelivered = undelivered
        self.sent = []
        self.pending = []

    def produce(self, topic, key, value, on_delivery):
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        self.pending.append(on_delivery)

    def poll(self, timeout):
        self._deliver()
        return 0

    def flush(self, timeout):
        self._deliver()
        return self.undelivered

    def _deliver(self):
        for callback in self.pending:
            callback(self.fail_with, Mock())
        self.pending.clear()


def test_every_record_passes_the_parser_of_the_materializer():
    for record in generate():
        parsed = parse_embedding_record(record.to_json(), SPEC)
        assert parsed.vector == record.vector
        assert parsed.entity_value == record.entity_value


def test_every_vector_has_the_dimension_and_unit_length():
    for record in generate():
        assert len(record.vector) == DIM
        assert math.isclose(math.sqrt(sum(v * v for v in record.vector)), 1.0, abs_tol=1e-6)


def test_the_same_seed_gives_the_same_records_and_another_seed_does_not():
    assert generate() == generate()
    assert generate(seed=8) != generate()


def test_each_entity_gets_one_update_per_round_and_the_last_round_is_at_the_end():
    records = generate()
    assert len(records) == 15
    assert records[0].entity_value == "user_000001"
    assert records[4].entity_value == "user_000005"

    times = [r.observation_time for r in records if r.entity_value == "user_000003"]
    assert times == [END - 2 * STEP, END - STEP, END]


def test_the_producer_sends_each_record_to_the_topic_with_its_entity_as_key():
    producer = FakeProducer()

    counts = module.produce(producer, SPEC, "topic", generate(entities=2, updates=2))

    assert [(topic, key) for topic, key, _ in producer.sent] == [
        ("topic", "user_000001"),
        ("topic", "user_000002"),
        ("topic", "user_000001"),
        ("topic", "user_000002"),
    ]
    assert (counts["sent"], counts["delivered"], counts["failed"]) == (4, 4, 0)


def test_a_full_queue_is_waited_out():
    producer = FakeProducer(buffer_errors=2)

    counts = module.produce(producer, SPEC, "topic", generate(entities=2, updates=1))

    assert len(producer.sent) == 2
    assert counts["delivered"] == 2


def test_a_record_that_the_parser_refuses_is_never_sent():
    bad = EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value="user_000001",
        model_version=SPEC.embedding.model_version,
        observation_time=END,
        vector=tuple([1.0] + [0.0] * DIM),
    )
    producer = FakeProducer()

    with pytest.raises(ValueError, match="embedding must be a list"):
        module.produce(producer, SPEC, "topic", [bad])

    assert producer.sent == []


def run_main(monkeypatch, producer, *extra):
    monkeypatch.setattr(module, "Producer", lambda config: producer)
    return module.main(
        [
            "--spec", str(SPEC_PATH),
            "--entities", "2",
            "--updates", "2",
            "--seed", "1",
            "--end", "2026-01-02T12:00:00+00:00",
            *extra,
        ]
    )  # fmt: skip


def test_main_reports_what_kafka_confirmed(monkeypatch, capsys):
    producer = FakeProducer()

    assert run_main(monkeypatch, producer) == 0

    summary = json.loads(capsys.readouterr().out)
    assert summary == {
        "sent": 4,
        "delivered": 4,
        "failed": 0,
        "undelivered": 0,
        "topic": SPEC.source,
    }


def test_main_fails_when_a_delivery_fails(monkeypatch, capsys):
    assert run_main(monkeypatch, FakeProducer(fail_with=Mock())) == 1
    assert json.loads(capsys.readouterr().out)["failed"] == 4


def test_main_fails_when_records_stay_undelivered(monkeypatch, capsys):
    assert run_main(monkeypatch, FakeProducer(undelivered=2)) == 1
    assert json.loads(capsys.readouterr().out)["undelivered"] == 2


@pytest.mark.parametrize("option", ["--entities", "--updates", "--step-seconds", "--rate"])
def test_a_value_that_is_not_positive_is_refused(option):
    with pytest.raises(SystemExit) as error:
        module.main([option, "0"])

    assert error.value.code == 2
