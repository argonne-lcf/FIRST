"""Schema selection for dynamically routed inference payloads."""

from typing import Any

from fastapi import Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from first_common.errors import NotFound
from first_common.schema.endpoints.base import BasePayload
from first_common.schema.endpoints.generic import GenericEndpointPayload
from first_common.schema.endpoints.registry import PAYLOAD_SCHEMAS
from first_common.schema.types import normalize_proxy_path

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


async def request_payload(request: Request, endpoint: str) -> tuple[str, BasePayload]:
    """
    Normalize the URL's endpoint and parse the body with its schema, using
    FastAPI's normal validation-error semantics.  Whether the requested model
    supports the endpoint is checked later, by InferenceService.
    """
    try:
        # Normalized like the catalog's supported_endpoints, so a leading or
        # trailing slash still matches.
        endpoint = normalize_proxy_path(endpoint)
    except ValueError:
        raise NotFound(f"Invalid inference endpoint {endpoint!r}") from None
    schema = PAYLOAD_SCHEMAS.get(endpoint, GenericEndpointPayload)
    body = await request.body()
    try:
        return endpoint, schema.model_validate_json(body)
    except ValidationError as exc:
        try:
            # Invalid JSON errors carry the raw bytes as input, which FastAPI's
            # 422 handler .decode()s: a non-UTF-8 body would crash it into a 500.
            body.decode()
        except UnicodeDecodeError:
            error = {
                "type": "string_unicode",
                "loc": ("body",),
                "msg": "Request body is not valid UTF-8 text",
            }
            raise RequestValidationError([error], body=body) from exc
        errors = [{**error, "loc": ("body", *error["loc"])} for error in exc.errors()]
        raise RequestValidationError(errors, body=body) from exc
