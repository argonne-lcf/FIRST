"""Registration of fixed-endpoint payload schemas."""

from collections.abc import Mapping
from functools import cache
from importlib import import_module
from typing import TypeVar

from .base import BasePayload

_Schema = TypeVar("_Schema", bound=BasePayload)
_SCHEMAS: dict[str, type[BasePayload]] = {}


def payload_schema(schema: type[_Schema]) -> type[_Schema]:
    """Register a payload class by the fixed endpoint it declares."""
    endpoint = schema.endpoint
    if (existing := _SCHEMAS.get(endpoint)) is not None and existing is not schema:
        raise TypeError(f"Duplicate payload schemas for endpoint {endpoint!r}")
    _SCHEMAS[endpoint] = schema
    return schema


@cache
def payload_schemas() -> Mapping[str, type[BasePayload]]:
    """Return registered payload schemas after loading their defining modules."""
    # Import lazily so every class can use payload_schema without circular imports.
    import_module(".llm", __package__)
    return _SCHEMAS
