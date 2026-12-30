"""Feature records for spec-driven count and ratio features (ADR-009).

A record is the JSON the generic Flink job emits for one entity and one window.
"""

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

from featureforge.spec.compiled_expression import compile_expression
from featureforge.spec.entity_key import encode_entity_value
from featureforge.spec.model import EVENTS_SEEN, FeatureSpec, Op, UpdatePolicy
from featureforge.spec.reference import names_in
from featureforge.streaming.contracts.count_vector import (
    CountVector,
    Direction,
    WriteOutcome,
    decide_count_vector_update,
)
from featureforge.streaming.contracts.window_replace import (
    WindowState,
    decide_window_replace_update,
)

SCHEMA_VERSION = "v1"
BASE_FIELDS = (
    "feature_schema_version",
    "feature_name",
    "observation_time",
    "window_start_exclusive",
)
ENTITY_VALUE = re.compile(r"\S+")


def stamp(moment: datetime) -> str:
    """Format a timestamp the way the Flink job does: UTC with a Z suffix."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class FeatureRecord:
    """One validated feature value for one entity and one observation window.

    A last_k component is a list of integers and lives in sequences. An approx_distinct
    component is an integer in counts, and the parser does not compare it with the events
    seen, because the estimate may exceed them by the error of the sketch (ADR-017). A
    window_replace record also carries the events seen of its window, which orders it
    against another record of the same window. key_parts holds every key field of the
    record, and entity_value is their encoding (ADR-022).
    """

    feature_name: str
    entity_key: str
    entity_value: str
    observation_time: datetime
    window_start_exclusive: datetime
    counts: Mapping[str, int | None]
    derived: Mapping[str, float | None]
    directions: Mapping[str, Direction] = field(default_factory=dict, compare=False)
    sequences: Mapping[str, tuple[int, ...]] = field(default_factory=dict)
    events_seen: int | None = None
    key_parts: Mapping[str, str] = field(default_factory=dict, compare=False)

    def vector(self) -> CountVector:
        if self.events_seen is not None:
            raise ValueError("a window_replace record has no count vector")
        return CountVector(
            entity=self.entity_value,
            observation_time=self.observation_time,
            counts=dict(self.counts),
            directions=dict(self.directions),
        )

    def window_state(self) -> WindowState:
        if self.events_seen is None:
            raise ValueError("only a window_replace record has events seen")
        return WindowState(
            entity=self.entity_value,
            observation_time=self.observation_time,
            events_seen=self.events_seen,
            values={**self.counts, **self.sequences},
        )

    def to_json(self) -> str:
        seen = {EVENTS_SEEN: self.events_seen} if self.events_seen is not None else {}
        return json.dumps(
            {
                "feature_schema_version": SCHEMA_VERSION,
                "feature_name": self.feature_name,
                **(self.key_parts or {self.entity_key: self.entity_value}),
                "observation_time": stamp(self.observation_time),
                "window_start_exclusive": stamp(self.window_start_exclusive),
                **self.counts,
                **{name: list(values) for name, values in self.sequences.items()},
                **self.derived,
                **seen,
            },
            sort_keys=True,
            separators=(",", ":"),
        )


def counter_names(spec: FeatureSpec) -> tuple[str, ...]:
    names = []
    for aggregation in spec.aggregations:
        if aggregation.op not in (
            Op.COUNT,
            Op.SUM,
            Op.MIN,
            Op.MAX,
            Op.LAST_K,
            Op.APPROX_DISTINCT,
        ):
            raise ValueError(
                f"only count, sum, min, max, last_k and approx_distinct aggregations are "
                f"supported, got "
                f"{aggregation.op.value} "
                f"for {aggregation.name}"
            )
        names.append(aggregation.name)
    return tuple(names)


def extreme_names(spec: FeatureSpec) -> frozenset[str]:
    """The components that are a minimum or a maximum. They are missing for an empty window."""
    return frozenset(a.name for a in spec.aggregations if a.op in (Op.MIN, Op.MAX))


def sequence_names(spec: FeatureSpec) -> frozenset[str]:
    """The components that are a list of the last k values (ADR-017)."""
    return frozenset(a.name for a in spec.aggregations if a.op is Op.LAST_K)


def component_directions(spec: FeatureSpec) -> dict[str, Direction]:
    """A minimum falls with added events, every other component grows (ADR-017)."""
    return {a.name: "down" if a.op is Op.MIN else "up" for a in spec.aggregations}


def record_layout(
    spec: FeatureSpec,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """Return the entity keys, counter names and derived names of a spec."""
    keys = tuple(spec.keys)
    counters = counter_names(spec)
    derived = tuple(spec.derived)
    taken = (*BASE_FIELDS, "spec_version", *keys, *counters, *derived)
    if len(set(taken)) != len(taken):
        raise ValueError(f"record field names of spec {spec.name} must be unique")
    return keys, counters, derived


def record_fields(spec: FeatureSpec) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    """Return the entity key, counter names and derived names of a spec with one key."""
    keys, counters, derived = record_layout(spec)
    if len(keys) != 1:
        raise ValueError("composite entity keys are not supported")
    return keys[0], counters, derived


def parse_time(value: object, name: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an ISO 8601 timestamp") from exc
    if parsed.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return parsed.astimezone(UTC)


class RecordDecoder:
    """Parse and validate the records of one spec.

    Built once per spec, so that a read does not recompute the field layout. It
    returns what parse_feature_record returns and raises what it raises.
    """

    def __init__(self, spec: FeatureSpec, *, composite_keys: bool = False) -> None:
        self._spec = spec
        self._keys, self._counters, self._derived_names = record_layout(spec)
        if len(self._keys) != 1 and not composite_keys:
            raise ValueError("composite entity keys are not supported")
        self._extremes = extreme_names(spec)
        self._sequences = sequence_names(spec)
        self._limits = {a.name: a.k for a in spec.aggregations if a.op is Op.LAST_K}
        self._event_counts = frozenset(a.name for a in spec.aggregations if a.op is Op.COUNT)
        self._tracks_seen = spec.online.update_policy is UpdatePolicy.WINDOW_REPLACE
        # A sum over a signed field may be negative, and only a window_replace spec allows it.
        self._signed_sums = (
            frozenset(a.name for a in spec.aggregations if a.op is Op.SUM)
            if self._tracks_seen
            else frozenset()
        )
        self._directions = component_directions(spec)
        self._expected = {
            *BASE_FIELDS,
            *self._keys,
            *self._counters,
            *self._derived_names,
            *([EVENTS_SEEN] if self._tracks_seen else []),
        }
        self._expressions = tuple((name, spec.derived[name]) for name in self._derived_names)
        for name, expression in self._expressions:
            if names_in(expression) & self._sequences:
                raise ValueError(f"derived value {name} cannot use a last_k aggregation")

    def _parse_sequence(self, name: str, value: object, events_seen: int | None) -> tuple[int, ...]:
        if not isinstance(value, list) or any(
            isinstance(item, bool) or not isinstance(item, int) for item in value
        ):
            raise ValueError(f"{name} must be a list of integers")
        limit = self._limits[name]
        if limit is not None and len(value) > limit:
            raise ValueError(f"{name} holds at most {limit} values")
        if events_seen is not None and len(value) > events_seen:
            raise ValueError(f"{name} cannot hold more values than {EVENTS_SEEN}")
        return tuple(value)

    def parse(self, payload: str | bytes) -> FeatureRecord:
        """Parse and validate one record against its spec. Raises ValueError."""
        spec = self._spec
        expected = self._expected

        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValueError("record must be a JSON object")

        # Optional: records of version 1 jobs and stored values do not carry it.
        if "spec_version" in data:
            version = data.pop("spec_version")
            if type(version) is not int or version != spec.version:
                raise ValueError(f"spec_version must be {spec.version}, got {version!r}")

        if data.keys() != expected:
            raise ValueError(
                f"record fields do not match spec {spec.name}: "
                f"missing {sorted(expected - data.keys())}, "
                f"unexpected {sorted(data.keys() - expected)}"
            )
        if data["feature_schema_version"] != SCHEMA_VERSION:
            raise ValueError(f"feature_schema_version must be {SCHEMA_VERSION}")
        if data["feature_name"] != spec.name:
            raise ValueError(f"feature_name must be {spec.name}")

        parts: dict[str, str] = {}
        for key in self._keys:
            part = data[key]
            if not isinstance(part, str) or not ENTITY_VALUE.fullmatch(part):
                raise ValueError(f"{key} must be a non-empty string without whitespace")
            parts[key] = part
        entity_value = encode_entity_value(self._keys, parts)

        observation_time = parse_time(data["observation_time"], "observation_time")
        window_start = parse_time(data["window_start_exclusive"], "window_start_exclusive")
        if observation_time - window_start != spec.window.size:
            raise ValueError(f"record window must be exactly {spec.window.size}")

        events_seen: int | None = None
        if self._tracks_seen:
            events_seen = data[EVENTS_SEEN]
            if isinstance(events_seen, bool) or not isinstance(events_seen, int) or events_seen < 1:
                raise ValueError(f"{EVENTS_SEEN} must be an integer of at least 1")

        counts: dict[str, int | None] = {}
        sequences: dict[str, tuple[int, ...]] = {}
        for name in self._counters:
            value = data[name]
            if name in self._sequences:
                sequences[name] = self._parse_sequence(name, value, events_seen)
                continue
            if name in self._extremes:
                if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
                    raise ValueError(f"{name} must be an integer or null")
            else:
                signed = name in self._signed_sums
                if (
                    isinstance(value, bool)
                    or not isinstance(value, int)
                    or (value < 0 and not signed)
                ):
                    raise ValueError(
                        f"{name} must be {'an' if signed else 'a non-negative'} integer"
                    )
                if events_seen is not None and name in self._event_counts and value > events_seen:
                    raise ValueError(f"{name} cannot exceed {EVENTS_SEEN}")
            counts[name] = value

        derived: dict[str, float | None] = {}
        for name, expression in self._expressions:
            value = data[name]
            if value is not None:
                if isinstance(value, bool) or not isinstance(value, int | float):
                    raise ValueError(f"{name} must be a number")
                if not math.isfinite(value):
                    raise ValueError(f"{name} must be finite")
            try:
                if any(counts.get(ref, 0) is None for ref in names_in(expression)):
                    expected_value = None
                else:
                    expected_value = compile_expression(expression)(counts)
            except ZeroDivisionError:
                expected_value = None
            if value is None:
                if expected_value is not None:
                    raise ValueError(f"{name} must be a number")
                derived[name] = None
                continue
            if expected_value is None or not math.isclose(
                value, expected_value, rel_tol=1e-12, abs_tol=1e-15
            ):
                raise ValueError(f"{name} must match its spec expression")
            derived[name] = value

        return FeatureRecord(
            feature_name=spec.name,
            entity_key=",".join(self._keys),
            entity_value=entity_value,
            observation_time=observation_time,
            window_start_exclusive=window_start,
            counts=counts,
            derived=derived,
            directions=self._directions,
            sequences=sequences,
            events_seen=events_seen,
            key_parts=parts,
        )


def parse_feature_record(
    payload: str | bytes, spec: FeatureSpec, *, composite_keys: bool = False
) -> FeatureRecord:
    """Parse and validate one record against its spec. Raises ValueError."""
    return RecordDecoder(spec, composite_keys=composite_keys).parse(payload)


def decide_record_update(stored: FeatureRecord | None, incoming: FeatureRecord) -> WriteOutcome:
    """Decide a write with the rule of the record's policy (ADR-009, ADR-017).

    A record with events seen belongs to a window_replace spec and is ordered by them. Every
    other record is a count vector, ordered componentwise by direction.
    """
    if incoming.events_seen is not None:
        return decide_window_replace_update(
            stored.window_state() if stored is not None else None, incoming.window_state()
        )
    return decide_count_vector_update(
        stored.vector() if stored is not None else None, incoming.vector()
    )
