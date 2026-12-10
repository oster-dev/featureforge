"""Encoding of the entity value of a spec with one or several keys (ADR-022)."""

import re
from collections.abc import Mapping, Sequence
from urllib.parse import quote, unquote

SEPARATOR = ":"
_PART = re.compile(r"\S+")


def encode_entity_value(keys: Sequence[str], values: Mapping[str, str]) -> str:
    """Return the raw value for one key, else the percent-encoded parts joined with a colon."""
    if not keys:
        raise ValueError("a spec needs at least one entity key")
    parts: list[str] = []
    for key in keys:
        value = values.get(key)
        if not isinstance(value, str) or not _PART.fullmatch(value):
            raise ValueError(f"{key} must be a non-empty string without whitespace")
        parts.append(value)
    if len(parts) == 1:
        return parts[0]
    return SEPARATOR.join(quote(part, safe="") for part in parts)


def decode_entity_value(keys: Sequence[str], entity_value: str) -> dict[str, str]:
    """Return the value of every key field, the inverse of encode_entity_value."""
    if not keys:
        raise ValueError("a spec needs at least one entity key")
    if len(keys) == 1:
        return {keys[0]: entity_value}
    parts = entity_value.split(SEPARATOR)
    if len(parts) != len(keys):
        raise ValueError(f"entity value has {len(parts)} parts, the spec has {len(keys)} keys")
    return {key: unquote(part) for key, part in zip(keys, parts, strict=True)}
