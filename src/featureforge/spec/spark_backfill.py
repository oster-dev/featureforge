"""Spec-driven Spark backfill evaluated at explicit observation times.

Computes the values of evaluate_spec (the oracle of ADR-008) for many entities
and observation times at once: window (t - size, t], identity conflicts checked
across the whole input before any filtering, a missing derived value and one that
divides by zero are null, never zero.

A backfill reads events and observation times only. It never reads or writes
availability time (ADR-010) and has no access to the history table.
"""

from __future__ import annotations

import ast
import operator
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from featureforge.spec.model import FeatureSpec, Op
from featureforge.spec.reference import names_in, validate_event_fields
from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.reference.user_play_count import EventIdentityConflictError

_ONE_MICROSECOND = timedelta(microseconds=1)
_COMPARE = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
}
_ARITH = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
}


def compile_expression(expr: str, columns: dict[str, Column]) -> Column:
    """Translate a validated spec expression into a Spark column without eval()."""
    return _compile(ast.parse(expr, mode="eval").body, columns)


def _compile(node: ast.AST, columns: dict[str, Column]) -> Column:
    if isinstance(node, ast.Constant):
        return F.lit(node.value)
    if isinstance(node, ast.Name):
        if node.id not in columns:
            raise ValueError(f"unknown name '{node.id}'")
        return columns[node.id]
    if isinstance(node, ast.UnaryOp):
        operand = _compile(node.operand, columns)
        if isinstance(node.op, ast.Not):
            return ~operand
        if isinstance(node.op, ast.USub):
            return -operand
    if isinstance(node, ast.BoolOp):
        parts = [_compile(value, columns) for value in node.values]
        combine = operator.and_ if isinstance(node.op, ast.And) else operator.or_
        return reduce(combine, parts)
    if isinstance(node, ast.BinOp) and type(node.op) in _ARITH:
        left = _compile(node.left, columns)
        right = _compile(node.right, columns)
        if isinstance(node.op, ast.Div):
            # Null instead of an error for a zero divisor, also with ANSI mode on.
            return F.when(right != F.lit(0), left / right)
        return _ARITH[type(node.op)](left, right)
    if isinstance(node, ast.Compare):
        return _compile_compare(node, columns)
    if isinstance(node, ast.IfExp):
        return F.when(_compile(node.test, columns), _compile(node.body, columns)).otherwise(
            _compile(node.orelse, columns)
        )
    raise ValueError(f"unsupported expression node {type(node).__name__}")


def _divides_by_zero(node: ast.AST, columns: dict[str, Column]) -> Column:
    """True for the rows where the reference evaluation of node would divide by zero.

    It follows the reference in what it evaluates: and, or, comparison chains and if
    expressions stop early, so a division in a branch that is not taken does not count.
    """

    def value(part: ast.AST) -> Column:
        return F.coalesce(_compile(part, columns).cast("boolean"), F.lit(False))

    def in_order(parts: Iterable[tuple[ast.AST, Column | None]]) -> Column:
        """Each part with the condition under which evaluation goes on past it."""
        reached, result = F.lit(True), F.lit(False)
        for part, goes_on in parts:
            result = result | (reached & _divides_by_zero(part, columns))
            if goes_on is not None:
                reached = reached & goes_on
        return result

    if isinstance(node, ast.UnaryOp):
        return _divides_by_zero(node.operand, columns)
    if isinstance(node, ast.BinOp):
        result = in_order([(node.left, None), (node.right, None)])
        if isinstance(node.op, ast.Div):
            zero = F.coalesce(_compile(node.right, columns) == F.lit(0), F.lit(False))
            result = result | zero
        return result
    if isinstance(node, ast.BoolOp):
        is_and = isinstance(node.op, ast.And)
        return in_order((part, value(part) if is_and else ~value(part)) for part in node.values)
    if isinstance(node, ast.Compare):
        operands = [node.left, *node.comparators]
        steps: list[tuple[ast.AST, Column | None]] = [(operands[0], None)]
        for index, right in enumerate(node.comparators):
            link = ast.Compare(left=operands[index], ops=[node.ops[index]], comparators=[right])
            steps.append((right, value(link)))
        return in_order(steps)
    if isinstance(node, ast.IfExp):
        test = value(node.test)
        return (
            _divides_by_zero(node.test, columns)
            | (test & _divides_by_zero(node.body, columns))
            | (~test & _divides_by_zero(node.orelse, columns))
        )
    return F.lit(False)


def compile_derived(expr: str, columns: dict[str, Column]) -> Column:
    """The Spark column of a derived value, null where evaluate_derived gives None."""
    missing = reduce(
        operator.or_, [columns[name].isNull() for name in sorted(names_in(expr))], F.lit(False)
    )
    undefined = missing | _divides_by_zero(ast.parse(expr, mode="eval").body, columns)
    return F.when(undefined, F.lit(None)).otherwise(compile_expression(expr, columns))


def _compile_compare(node: ast.Compare, columns: dict[str, Column]) -> Column:
    left_node = node.left
    parts: list[Column] = []
    for op, right_node in zip(node.ops, node.comparators, strict=True):
        left = _compile(left_node, columns)
        if isinstance(op, (ast.In, ast.NotIn)):
            if not isinstance(right_node, (ast.Tuple, ast.List)):
                raise ValueError("in and not in need a literal list or tuple")
            constants = [item.value for item in right_node.elts if isinstance(item, ast.Constant)]
            if len(constants) != len(right_node.elts):
                raise ValueError("in and not in only support constants")
            member = left.isin(constants)
            parts.append(member if isinstance(op, ast.In) else ~member)
        elif type(op) in _COMPARE:
            parts.append(_COMPARE[type(op)](left, _compile(right_node, columns)))
        else:
            raise ValueError(f"unsupported comparison {type(op).__name__}")
        left_node = right_node
    return reduce(operator.and_, parts)


def _require_columns(label: str, frame: DataFrame, required: set[str]) -> None:
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"{label} frame is missing columns {sorted(missing)}")


def _reject_identity_conflicts(spec: FeatureSpec, events: DataFrame) -> None:
    key = spec.dedupe.key
    payload = [name for name in InteractionEventV1.model_fields if name != "ingested_at"]
    conflict = (
        events.groupBy(key)
        .agg(F.size(F.collect_set(F.struct(*payload))).alias("variants"))
        .filter(F.col("variants") > 1)
        .limit(1)
        .collect()
    )
    if conflict:
        raise EventIdentityConflictError(
            f"Conflicting logical payload for {key}={conflict[0][key]}"
        )


def _approx_distinct(condition: Column, column: str) -> Column:
    """The sketch estimate of the distinct values of the matching events (ADR-017).

    Spark collects the exact set of the values, which a batch may hold, and applies the
    function that Flink applies to its sketch, so the training value equals the served
    value exactly. A group without a match collects nothing and gives 0.
    """
    from featureforge.spec.kmv import distinct_estimate

    estimate = F.udf(lambda values: distinct_estimate(values or []), LongType())
    return estimate(F.collect_set(F.when(condition, F.col(column))))


def _last_k(condition: Column, column: str, k: int) -> Column:
    """The last k values of the matching events, oldest first, ordered like the reference.

    Events order by (event_time, event_id). The struct fields compare in that order, and the
    value comes last. A group without matching events collects nothing, so it gives an empty
    array, not null. The start of the slice cannot be negative, because slice returns an empty
    array when a negative start reaches past the first element.
    """
    entries = F.collect_list(
        F.when(
            condition,
            F.struct(
                F.col("_event_us").alias("event_us"),
                F.col("event_id").cast("string").alias("event_id"),
                F.col(column).alias("value"),
            ),
        )
    )
    ordered = F.transform(F.sort_array(entries), lambda entry: entry["value"])
    start = F.greatest(F.lit(1), F.size(ordered) - F.lit(k) + F.lit(1))
    return F.slice(ordered, start, k)


_SUPPORTED_OPS = frozenset(
    {Op.COUNT, Op.SUM, Op.AVG, Op.MIN, Op.MAX, Op.LAST_K, Op.APPROX_DISTINCT}
)


def backfill_spec(spec: FeatureSpec, events: DataFrame, observations: DataFrame) -> DataFrame:
    """Evaluate the spec for every distinct row of observations over (t - size, t].

    events carries the InteractionEventV1 fields with event_time as timestamp.
    observations carries the spec keys and observation_time as timestamp.
    """
    validate_event_fields(spec)
    unsupported = sorted({a.op.value for a in spec.aggregations if a.op not in _SUPPORTED_OPS})
    if unsupported:
        raise NotImplementedError(
            "spark backfill supports count, sum, avg, min, max, last_k and approx_distinct "
            "aggregations only; "
            f"unsupported: {unsupported}"
        )
    _require_columns("events", events, set(InteractionEventV1.model_fields))
    _require_columns("observations", observations, {*spec.keys, "observation_time"})
    _reject_identity_conflicts(spec, events)

    size_us = spec.window.size // _ONE_MICROSECOND
    deduplicated = events.dropDuplicates([spec.dedupe.key]).withColumn(
        "_event_us", F.unix_micros("event_time")
    )
    # A repeated observation is one question. Without distinct() the join would count every
    # event once per repetition.
    pairs = (
        observations.select(*spec.keys, "observation_time")
        .distinct()
        .withColumn("_obs_us", F.unix_micros("observation_time"))
    )
    joined = pairs.join(deduplicated, on=spec.keys, how="left")
    in_window = (F.col("_event_us") > F.col("_obs_us") - F.lit(size_us)) & (
        F.col("_event_us") <= F.col("_obs_us")
    )

    event_columns = {name: F.col(name) for name in InteractionEventV1.model_fields}
    aggregates = []
    for agg in spec.aggregations:
        condition = in_window
        if agg.filter is not None:
            condition = in_window & compile_expression(agg.filter, event_columns)
        if agg.op is Op.COUNT:
            aggregate = F.count(F.when(condition, F.lit(1)))
        else:
            if agg.column is None:
                raise ValueError(f"aggregation '{agg.name}' needs a column")
            values = F.when(condition, F.col(agg.column))
            # count and sum over no events are 0, avg, min and max over none are missing (ADR-008)
            if agg.op is Op.SUM:
                aggregate = F.coalesce(F.sum(values), F.lit(0))
            elif agg.op is Op.MIN:
                aggregate = F.min(values)
            elif agg.op is Op.MAX:
                aggregate = F.max(values)
            elif agg.op is Op.LAST_K:
                if agg.k is None:
                    raise ValueError(f"aggregation '{agg.name}' needs k")
                aggregate = _last_k(condition, agg.column, agg.k)
            elif agg.op is Op.APPROX_DISTINCT:
                aggregate = _approx_distinct(condition, agg.column)
            else:
                aggregate = F.avg(values)
        aggregates.append(aggregate.alias(agg.name))
    result = joined.groupBy(*spec.keys, "observation_time").agg(*aggregates)

    aggregate_columns = {agg.name: F.col(agg.name) for agg in spec.aggregations}
    for name, expr in spec.derived.items():
        result = result.withColumn(name, compile_derived(expr, aggregate_columns))

    window_start = F.timestamp_micros(F.unix_micros("observation_time") - F.lit(size_us))
    return result.select(
        *spec.keys,
        "observation_time",
        window_start.alias("window_start_exclusive"),
        *[agg.name for agg in spec.aggregations],
        *spec.derived,
    )


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("event_time_us", LongType(), nullable=False),
        StructField("ingested_at_us", LongType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("content_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("play_seconds", LongType(), nullable=False),
        StructField("source", StringType(), nullable=False),
        StructField("schema_version", StringType(), nullable=False),
    ]
)


def _micros(moment: datetime) -> int:
    return (moment - _EPOCH) // _ONE_MICROSECOND


def create_local_session(app_name: str = "featureforge-spec-backfill") -> SparkSession:
    """Create or reuse a local Spark session pinned to UTC."""
    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def events_to_frame(spark: SparkSession, events: Iterable[InteractionEventV1]) -> DataFrame:
    """Build the events frame of backfill_spec from validated events, in exact microseconds."""
    rows = [
        (
            str(event.event_id),
            _micros(event.event_time),
            _micros(event.ingested_at),
            event.user_id,
            event.content_id,
            event.event_type,
            event.play_seconds,
            event.source,
            event.schema_version,
        )
        for event in events
    ]
    return (
        spark.createDataFrame(rows, _EVENT_SCHEMA)
        .withColumn("event_time", F.timestamp_micros("event_time_us"))
        .withColumn("ingested_at", F.timestamp_micros("ingested_at_us"))
        .drop("event_time_us", "ingested_at_us")
    )


def observations_to_frame(
    spark: SparkSession,
    spec: FeatureSpec,
    pairs: Iterable[tuple[Mapping[str, str], datetime]],
) -> DataFrame:
    """Build the observations frame of backfill_spec from entity and time pairs."""
    schema = StructType(
        [StructField(key, StringType(), nullable=False) for key in spec.keys]
        + [StructField("observation_us", LongType(), nullable=False)]
    )
    rows = [(*(entity[key] for key in spec.keys), _micros(moment)) for entity, moment in pairs]
    return (
        spark.createDataFrame(rows, schema)
        .withColumn("observation_time", F.timestamp_micros("observation_us"))
        .drop("observation_us")
    )
