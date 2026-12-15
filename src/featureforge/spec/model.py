"""Declarative feature specification (ADR-008).

A spec is data. It is validated here before anything is executed, and the
expressions it contains are restricted to a small, side-effect-free subset.
"""

from __future__ import annotations

import ast
import re
from datetime import timedelta
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_validator,
)

_DURATION = re.compile(r"^(\d+)(s|m|h|d)$")
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_duration(value: object) -> timedelta:
    """Parse '<int><s|m|h|d>' (for example '24h') into a timedelta."""
    if isinstance(value, timedelta):
        return value
    match = _DURATION.match(value.strip()) if isinstance(value, str) else None
    if match is None:
        raise ValueError(f"invalid duration {value!r}; use <int><s|m|h|d>, for example '24h'")
    return timedelta(seconds=int(match[1]) * _UNIT_SECONDS[match[2]])


Duration = Annotated[timedelta, BeforeValidator(parse_duration)]

_BOOL_NODES: tuple[type[ast.AST], ...] = (
    ast.Expression,
    ast.BoolOp,
    ast.And,
    ast.Or,
    ast.UnaryOp,
    ast.Not,
    ast.Compare,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
    ast.In,
    ast.NotIn,
    ast.Name,
    ast.Load,
    ast.Constant,
    ast.Tuple,
    ast.List,
)

_ARITH_NODES: tuple[type[ast.AST], ...] = _BOOL_NODES + (
    ast.BinOp,
    ast.Add,
    ast.Sub,
    ast.Mult,
    ast.Div,
    ast.IfExp,
    ast.USub,
)


def check_expression(expr: str, allowed: tuple[type[ast.AST], ...]) -> set[str]:
    """Reject expressions outside the allowed node set; return referenced names."""
    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"invalid expression {expr!r}: {exc.msg}") from None
    names: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, allowed):
            raise ValueError(f"{type(node).__name__} is not allowed in expression {expr!r}")
        if isinstance(node, ast.Name):
            names.add(node.id)
    return names


# The field that a window_replace record carries as its version (ADR-017).
EVENTS_SEEN = "events_seen"


class Op(StrEnum):
    COUNT = "count"
    SUM = "sum"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    LAST_K = "last_k"
    APPROX_DISTINCT = "approx_distinct"


class UpdatePolicy(StrEnum):
    APPEND_ONLY = "append_only"
    COMPONENTWISE_MONOTONIC = "componentwise_monotonic"
    WINDOW_REPLACE = "window_replace"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Aggregation(_Strict):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    op: Op
    column: str | None = None
    filter: str | None = None
    k: int | None = Field(default=None, ge=1, le=100)

    @model_validator(mode="after")
    def _check(self) -> Aggregation:
        if self.op is not Op.COUNT and not self.column:
            raise ValueError(f"aggregation '{self.name}': op {self.op.value} needs 'column'")
        if self.op is Op.LAST_K and self.k is None:
            raise ValueError(f"aggregation '{self.name}': last_k needs 'k'")
        if self.op is not Op.LAST_K and self.k is not None:
            raise ValueError(f"aggregation '{self.name}': 'k' is only valid for last_k")
        if self.filter:
            check_expression(self.filter, _BOOL_NODES)
        return self


class Window(_Strict):
    size: Duration
    slide: Duration
    boundary: Literal["right_closed"]

    @model_validator(mode="after")
    def _check(self) -> Window:
        if self.size <= timedelta(0) or self.slide <= timedelta(0):
            raise ValueError("window size and slide must be positive")
        if self.slide > self.size or self.size % self.slide != timedelta(0):
            raise ValueError("window slide must divide window size")
        return self


class Lateness(_Strict):
    watermark_delay: Duration
    allowed: Duration


class Dedupe(_Strict):
    key: str
    ttl: Duration


class FallbackPolicy(StrEnum):
    OMIT = "omit"
    DEFAULT_VALUE = "default_value"
    FAIL = "fail"


class Fallback(_Strict):
    policy: FallbackPolicy = FallbackPolicy.OMIT
    defaults: dict[str, float] = Field(default_factory=dict)


class Online(_Strict):
    store: Literal["redis", "cassandra"]
    ttl: Duration
    update_policy: UpdatePolicy
    fallback: Fallback = Field(default_factory=Fallback)


class Offline(_Strict):
    store: Literal["iceberg"]
    table: str = Field(pattern=r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")


class FeatureSpec(_Strict):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    version: int = Field(ge=1)
    owner: str
    description: str
    entity: str | list[str]
    source: str
    aggregations: list[Aggregation] = Field(min_length=1)
    derived: dict[str, str] = Field(default_factory=dict)
    window: Window
    lateness: Lateness
    dedupe: Dedupe
    online: Online
    offline: Offline
    freshness_slo: Duration

    @property
    def keys(self) -> list[str]:
        return [self.entity] if isinstance(self.entity, str) else list(self.entity)

    @model_validator(mode="after")
    def _check(self) -> FeatureSpec:
        agg_names = [a.name for a in self.aggregations]
        if len(set(agg_names)) != len(agg_names):
            raise ValueError("aggregation names must be unique")

        clash = set(agg_names) & set(self.derived)
        if clash:
            raise ValueError(f"derived names clash with aggregations: {sorted(clash)}")
        if self.online.update_policy is UpdatePolicy.WINDOW_REPLACE and EVENTS_SEEN in {
            *agg_names,
            *self.derived,
        }:
            raise ValueError(
                f"the name '{EVENTS_SEEN}' is reserved for the events seen of a "
                "window_replace spec (ADR-017)"
            )

        for dname, expr in self.derived.items():
            unknown = check_expression(expr, _ARITH_NODES) - set(agg_names)
            if unknown:
                raise ValueError(
                    f"derived '{dname}' references unknown names {sorted(unknown)}; "
                    f"available: {sorted(agg_names)}"
                )

        need = self.window.size + self.lateness.allowed
        if self.dedupe.ttl < need:
            raise ValueError(
                f"dedupe.ttl ({self.dedupe.ttl}) must be >= window.size + lateness.allowed ({need})"
            )
        if self.online.ttl < self.window.size:
            raise ValueError("online.ttl must be >= window.size")
        floor = self.lateness.watermark_delay + self.window.slide
        if self.freshness_slo <= floor:
            raise ValueError(
                f"freshness_slo ({self.freshness_slo}) must be > lateness.watermark_delay "
                f"+ window.slide ({floor}): a window is emitted after the watermark passes "
                "its end, so the newest record is at least that old"
            )

        fallback = self.online.fallback
        if fallback.policy is FallbackPolicy.DEFAULT_VALUE:
            if any(a.op is Op.LAST_K for a in self.aggregations):
                raise ValueError(
                    "online.fallback.policy default_value cannot name a last_k "
                    "aggregation: its value is a list and a default is a number"
                )
            expected_defaults = {*agg_names, *self.derived}
            if set(fallback.defaults) != expected_defaults:
                raise ValueError(
                    f"online.fallback.defaults must name exactly {sorted(expected_defaults)}"
                )
        elif fallback.defaults:
            raise ValueError("online.fallback.defaults requires the policy default_value")

        policy = self.online.update_policy
        monotone_ops: dict[UpdatePolicy, tuple[Op, ...]] = {
            UpdatePolicy.APPEND_ONLY: (Op.COUNT,),
            UpdatePolicy.COMPONENTWISE_MONOTONIC: (Op.COUNT, Op.SUM, Op.MIN, Op.MAX),
        }
        allowed = monotone_ops.get(policy)
        if allowed is not None and any(a.op not in allowed for a in self.aggregations):
            names = [op.value for op in allowed]
            listed = names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]
            raise ValueError(
                f"update_policy {policy.value} supports only {listed} aggregations; "
                "express avg as a derived value over a sum and a count, "
                "or use window_replace for other operators (see ADR-017)"
            )
        if policy is UpdatePolicy.APPEND_ONLY and len(self.aggregations) != 1:
            raise ValueError("append_only requires exactly one aggregation")
        return self
