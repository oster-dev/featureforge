"""Compute a count/ratio feature from a FeatureSpec in continuous or bounded mode."""

import argparse
import json

from pyflink.common import Configuration, Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedProcessFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import SlidingEventTimeWindows

from featureforge.spec.flink_plan import (
    accumulate,
    build_flink_plan,
    closing_record,
    dedupe_value,
    default_job_names,
    entity_value,
    feature_record,
    late_event_record,
    utc_ms,
)
from featureforge.spec.flink_plan import merge as merge_accumulators
from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.contracts.feature_time import (
    right_closed_timestamp_ms,
)
from featureforge.streaming.reference.user_play_count import (
    EventIdentityConflictError,
)

BOOTSTRAP_SERVERS = "kafka:29092"


class FeatureTimestampAssigner(TimestampAssigner):
    """Preserve the reference's right-closed window membership."""

    def extract_timestamp(self, value, record_timestamp):
        event = InteractionEventV1.model_validate_json(value)
        return right_closed_timestamp_ms(event.event_time)


class DeduplicateEvents(KeyedProcessFunction):
    """Deduplicate by the spec's dedupe key within the spec's retention horizon."""

    def __init__(self, dedupe_ttl_ms: int):
        self.dedupe_ttl_ms = dedupe_ttl_ms

    def open(self, runtime_context):
        descriptor = ValueStateDescriptor("logical-event-payload-v1", Types.STRING())
        self.logical_payload = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        event = InteractionEventV1.model_validate_json(value)
        logical_payload = json.dumps(
            event.model_dump(mode="json", exclude={"ingested_at"}),
            sort_keys=True,
            separators=(",", ":"),
        )
        previous_payload = self.logical_payload.value()

        if previous_payload is None:
            self.logical_payload.update(logical_payload)
            timers = ctx.timer_service()
            timers.register_processing_time_timer(
                timers.current_processing_time() + self.dedupe_ttl_ms
            )
            yield value
            return

        if previous_payload != logical_payload:
            raise EventIdentityConflictError(
                f"Conflicting logical payload for event_id={event.event_id}"
            )

    def on_timer(self, timestamp, ctx):
        # PyFlink 1.20 state TTL does not expire this state (FLINK-34625), so expire it here.
        self.logical_payload.clear()
        yield from ()


class AggregateEvents(AggregateFunction):
    """Keep the state of the plan for each entity and window (the layout is in flink_plan)."""

    def __init__(self, plan):
        self.plan = plan

    def create_accumulator(self):
        return self.plan.zero

    def add(self, value, accumulator):
        return accumulate(self.plan, json.loads(value), tuple(accumulator))

    def get_result(self, accumulator):
        return accumulator

    def merge(self, left, right):
        return merge_accumulators(self.plan, tuple(left), tuple(right))


class EmitFeature(ProcessWindowFunction):
    """Attach entity and reference-compatible window metadata."""

    def __init__(self, plan):
        self.plan = plan

    def process(self, key, context, elements):
        window = context.window()
        state = next(iter(elements))
        accumulator = tuple(slot if isinstance(slot, tuple) else int(slot) for slot in state)
        yield feature_record(self.plan, key, window.start, window.end, accumulator)


class CloseEmptyWindows(KeyedProcessFunction):
    """Publish the closing record of a key when no window with events follows its last record."""

    def __init__(self, plan):
        self.plan = plan

    def open(self, runtime_context):
        self.last_record = runtime_context.get_state(
            ValueStateDescriptor("last-record-v1", Types.STRING())
        )
        self.deadline = runtime_context.get_state(
            ValueStateDescriptor("closing-deadline-v1", Types.LONG())
        )
        self.closed_until = runtime_context.get_state(
            ValueStateDescriptor("closed-until-v1", Types.LONG())
        )

    def process_element(self, value, ctx):
        observation_ms = utc_ms(json.loads(value)["observation_time"])
        closed = self.closed_until.value()
        if closed is not None and observation_ms <= closed:
            # A late firing of a window that was closed already must not open a second burst.
            yield value
            return
        stored = self.last_record.value()
        if stored is not None:
            stored_ms = utc_ms(json.loads(stored)["observation_time"])
            if observation_ms < stored_ms:
                yield value
                return
            if observation_ms > stored_ms + self.plan.window_slide_ms:
                # No window had events between the two records, and a jump of the watermark
                # brings both before the timer, so the empty window is closed here.
                yield closing_record(self.plan, stored)
        yield value
        timers = ctx.timer_service()
        previous = self.deadline.value()
        if previous is not None:
            timers.delete_event_time_timer(previous)
        # The first empty window ends one slide later; the timer fires when that window would.
        deadline = observation_ms + self.plan.window_slide_ms - 1
        timers.register_event_time_timer(deadline)
        self.last_record.update(value)
        self.deadline.update(deadline)

    def on_timer(self, timestamp, ctx):
        stored = self.last_record.value()
        if stored is not None and timestamp == self.deadline.value():
            self.last_record.clear()
            self.deadline.clear()
            closing = closing_record(self.plan, stored)
            closed = utc_ms(json.loads(closing)["observation_time"])
            timers = ctx.timer_service()
            previous = self.closed_until.value()
            if previous is not None:
                timers.delete_event_time_timer(previous + self.plan.allowed_lateness_ms)
            self.closed_until.update(closed)
            # After the allowed lateness no window of this key fires late up to the closing time.
            timers.register_event_time_timer(closed + self.plan.allowed_lateness_ms)
            yield closing
        else:
            closed = self.closed_until.value()
            if closed is not None and timestamp == closed + self.plan.allowed_lateness_ms:
                self.closed_until.clear()


def kafka_sink(topic: str, *, bootstrap_servers: str) -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compute a count/ratio feature from a spec.")
    parser.add_argument("--spec", required=True)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--input-topic", default=None)
    parser.add_argument("--feature-topic", default=None)
    parser.add_argument("--late-topic", default=None)
    parser.add_argument("--group-id", default=None)
    parser.add_argument("--job-name", default=None)
    parser.add_argument("--bounded", action="store_true")
    parser.add_argument(
        "--close-empty-windows",
        action="store_true",
        help="Publish a closing record with the empty values for the first window after the "
        "last one with events, so that the feature does not keep its last non-zero value "
        "(ADR-034). Only for specs without events_seen. Off by default.",
    )
    parser.add_argument(
        "--no-restart",
        action="store_true",
        help="Disable automatic job restarts for fail-fast diagnostic runs.",
    )
    parser.add_argument(
        "--source-parallelism",
        type=int,
        default=1,
        help="Parallelism of the Kafka source and the watermark generator. Set it to the "
        "number of partitions of the input topic, so that every subtask reads one partition "
        "and the watermark is per partition. The rest of the job uses the parallelism of "
        "'flink run --parallelism'.",
    )
    parser.add_argument(
        "--idle-timeout-seconds",
        type=float,
        default=None,
        help="Mark a source subtask idle after this many seconds without a record, so that "
        "a subtask without a partition or data does not hold back the watermark. Off by "
        "default: an event that arrives after the watermark moved on without its partition "
        "is late.",
    )
    return parser.parse_args()


def main() -> None:
    arguments = parse_arguments()

    spec = load_spec(arguments.spec)
    plan = build_flink_plan(spec, composite_keys=True)
    if arguments.close_empty_windows and plan.events_seen_slot is not None:
        raise ValueError(
            "--close-empty-windows needs a spec without events_seen (ADR-034); "
            f"{plan.feature_name} is a window_replace spec"
        )
    slug = plan.feature_name.replace("_", "-")

    names = default_job_names(plan)
    input_topic = arguments.input_topic or spec.source
    feature_topic = arguments.feature_topic or names.feature_topic
    late_topic = arguments.late_topic or names.late_topic
    group_id = arguments.group_id or names.group_id
    job_name = arguments.job_name or f"featureforge-stream-{slug}-spec"
    late_events = OutputTag(f"{slug}-late", Types.STRING())

    configuration = Configuration()
    if arguments.no_restart:
        configuration.set_string("restart-strategy.type", "none")

    env = StreamExecutionEnvironment.get_execution_environment(configuration)
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    downstream_parallelism = env.get_parallelism()
    env.set_parallelism(arguments.source_parallelism)
    env.enable_checkpointing(10_000)

    source_builder = (
        KafkaSource.builder()
        .set_bootstrap_servers(arguments.bootstrap_servers)
        .set_topics(input_topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
    )

    if arguments.bounded:
        source_builder.set_bounded(KafkaOffsetsInitializer.latest())

    raw_events = env.from_source(
        source_builder.build(),
        WatermarkStrategy.no_watermarks(),
        "validated-interaction-events-source",
    )

    watermarks = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_millis(plan.watermark_delay_ms)
    )
    if arguments.idle_timeout_seconds is not None:
        watermarks = watermarks.with_idleness(
            Duration.of_millis(round(arguments.idle_timeout_seconds * 1000))
        )

    timed_events = raw_events.assign_timestamps_and_watermarks(
        watermarks.with_timestamp_assigner(FeatureTimestampAssigner())
    )
    env.set_parallelism(downstream_parallelism)

    unique_events = (
        timed_events.key_by(lambda payload: dedupe_value(plan, payload), key_type=Types.STRING())
        .process(DeduplicateEvents(plan.dedupe_ttl_ms), output_type=Types.STRING())
        .name("deduplicate-by-dedupe-key")
        .uid(names.dedupe_uid)
    )

    windowed = (
        unique_events.key_by(lambda payload: entity_value(plan, payload), key_type=Types.STRING())
        .window(
            SlidingEventTimeWindows.of(
                Time.milliseconds(plan.window_size_ms),
                Time.milliseconds(plan.window_slide_ms),
            )
        )
        .allowed_lateness(plan.allowed_lateness_ms)
        .side_output_late_data(late_events)
        .aggregate(
            AggregateEvents(plan),
            EmitFeature(plan),
            accumulator_type=(
                Types.PICKLED_BYTE_ARRAY()
                if plan.buffered
                else Types.TUPLE([Types.LONG()] * plan.slots)
            ),
            output_type=Types.STRING(),
        )
        .name(f"{slug}-spec-windows")
        .uid(names.window_uid)
    )

    features = windowed
    if arguments.close_empty_windows:
        features = (
            windowed.key_by(lambda record: entity_value(plan, record), key_type=Types.STRING())
            .process(CloseEmptyWindows(plan), output_type=Types.STRING())
            .name(f"{slug}-close-empty-windows")
            .uid(f"{names.window_uid}-close-empty")
        )

    features.sink_to(kafka_sink(feature_topic, bootstrap_servers=arguments.bootstrap_servers)).name(
        f"{slug}-spec-kafka-sink"
    )

    windowed.get_side_output(late_events).map(
        lambda payload: late_event_record(plan, payload),
        output_type=Types.STRING(),
    ).sink_to(kafka_sink(late_topic, bootstrap_servers=arguments.bootstrap_servers)).name(
        "late-events-kafka-sink"
    )

    env.execute(job_name)


if __name__ == "__main__":
    main()
