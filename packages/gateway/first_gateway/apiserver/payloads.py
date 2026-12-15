"""Schema selection for dynamically routed inference payloads."""

from collections.abc import Collection
from typing import Any

from fastapi import HTTPException, Request
from fastapi.exceptions import RequestValidationError
from pydantic import TypeAdapter, ValidationError

from first_common.schema.endpoints.base import BasePayload
from first_common.schema.endpoints.generic import GenericEndpointPayload
from first_common.schema.endpoints.registry import payload_schemas

_OBJECT = TypeAdapter(dict[str, Any])

# A dynamic route has one OpenAPI request body. Describe the JSON object
# honestly rather than pretending every endpoint uses the same typed payload.
INFERENCE_OPENAPI_EXTRA: dict[str, Any] = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": {
                    "type": "object",
                    "description": (
                        "Request body for the selected endpoint. Common endpoints have "
                        "typed payloads; other supported endpoints pass backend-specific "
                        "fields through unchanged."
                    ),
                }
            }
        },
    }
}
ENDPOINT_PATH_DESCRIPTION = (
    "Endpoint path from the Model's supported_endpoints; for example, "
    "chat/completions. It may contain slashes."
)


def _schema_for_endpoint(
    endpoint: str, supported_endpoints: Collection[str]
) -> type[BasePayload]:
    if (schema := payload_schemas().get(endpoint)) is not None:
        return schema
    if endpoint not in supported_endpoints:
        raise HTTPException(
            status_code=404, detail=f"Unknown inference endpoint {endpoint!r}"
        )
    return GenericEndpointPayload


async def request_payload(
    request: Request, endpoint: str, *, supported_endpoints: Collection[str]
) -> BasePayload:
    """Parse a request with FastAPI's normal validation-error semantics."""
    # Match the catalog's normalized endpoint names when callers include a
    # trailing slash; the catch-all otherwise accepts it as a distinct path.
    endpoint = endpoint.rstrip("/")
    schema = _schema_for_endpoint(endpoint, supported_endpoints)
    body = await request.body()
    try:
        if schema is GenericEndpointPayload:
            data = _OBJECT.validate_json(body)
            return GenericEndpointPayload.model_validate(data | {"endpoint": endpoint})
        return schema.model_validate_json(body)
    except ValidationError as exc:
        errors = [{**error, "loc": ("body", *error["loc"])} for error in exc.errors()]
        raise RequestValidationError(errors, body=body) from exc
