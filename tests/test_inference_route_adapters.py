"""Dynamic route selection and validation for inference payloads."""

import gzip
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient

from first_common.errors import NotFound
from first_common.schema.endpoints.generic import GenericEndpointPayload
from first_common.schema.endpoints.llm import (
    AnthropicMessagesPayload,
    OpenAIChatCompletionsPayload,
    OpenAICompletionsPayload,
    OpenAIEmbeddingsPayload,
    OpenAIResponsesPayload,
)
from first_common.schema.endpoints.registry import PAYLOAD_SCHEMAS
from first_gateway.apiserver.payloads import request_payload
from first_gateway.apiserver.routes.inference import router
from first_gateway.apiserver.routes.v1_compat import router as v1_router
from first_gateway.services.usage import USAGE_PARSERS

_PROTOCOLS = (
    ("chat/completions", {"model": "m", "messages": []}, OpenAIChatCompletionsPayload),
    ("completions", {"model": "m", "prompt": "hello"}, OpenAICompletionsPayload),
    ("responses", {"model": "m", "input": "hello"}, OpenAIResponsesPayload),
    (
        "messages",
        {"model": "m", "messages": [], "max_tokens": 1},
        AnthropicMessagesPayload,
    ),
    ("embeddings", {"model": "m", "input": "hello"}, OpenAIEmbeddingsPayload),
    ("tasks", {"model": "m", "input": "example"}, GenericEndpointPayload),
    (
        "promptable-segmentation",
        {"model": "sam3", "inference_type": "batch", "data_uri": "/staging/in.tar"},
        GenericEndpointPayload,
    ),
    (
        "segmentation",
        {"model": "dinov3", "input_dir": "/staging/images"},
        GenericEndpointPayload,
    ),
    (
        "triton-rpc",
        {"model": "amsc-d3/nugraph2", "inputs": []},
        GenericEndpointPayload,
    ),
)
_NON_IDEMPOTENT = {"tasks", "promptable-segmentation", "segmentation", "triton-rpc"}


def _request(body: bytes) -> Request:
    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    return Request({"type": "http", "method": "POST", "headers": []}, receive)


@pytest.mark.parametrize(("endpoint", "body", "schema"), _PROTOCOLS)
async def test_endpoint_selects_typed_or_generic_payload(
    endpoint: str, body: dict[str, Any], schema: type[Any]
) -> None:
    resolved, payload = await request_payload(
        _request(json.dumps(body).encode()), endpoint
    )
    assert resolved == endpoint
    assert type(payload) is schema
    assert payload.retry_read_timeout is (endpoint not in _NON_IDEMPOTENT)


@pytest.mark.parametrize("slashes", [("/", ""), ("", "/"), ("/", "/"), (" /", "/ ")])
@pytest.mark.parametrize(("endpoint", "body", "schema"), _PROTOCOLS)
async def test_surrounding_slashes_normalize_to_catalog_endpoint(
    endpoint: str, body: dict[str, Any], schema: type[Any], slashes: tuple[str, str]
) -> None:
    lead, trail = slashes
    resolved, payload = await request_payload(
        _request(json.dumps(body).encode()), f"{lead}{endpoint}{trail}"
    )
    assert resolved == endpoint
    assert type(payload) is schema


async def test_unregistered_endpoint_passes_body_through_unchanged() -> None:
    # The URL selects the endpoint; a body field named "endpoint" is just data.
    body = b'{"model":"m","blob":"AAAA","endpoint":"backend-field"}'
    resolved, payload = await request_payload(_request(body), "image/process")
    assert resolved == "image/process"
    assert type(payload) is GenericEndpointPayload
    assert payload.model_dump(exclude_unset=True, mode="json") == {
        "model": "m",
        "blob": "AAAA",
        "endpoint": "backend-field",
    }
    assert payload.retry_read_timeout is False


@pytest.mark.parametrize("endpoint", ["", "/", "a/../b", "a/./b", "a b", "a//b"])
async def test_invalid_endpoint_path_returns_404_before_body(endpoint: str) -> None:
    async def fail_receive() -> dict[str, Any]:
        raise AssertionError("Invalid endpoints must not read the body")

    request = Request({"type": "http", "method": "POST", "headers": []}, fail_receive)
    with pytest.raises(NotFound):
        await request_payload(request, endpoint)


@pytest.mark.parametrize("body", [b"{", b"[]", b'{"model":"m"}'])
async def test_dynamic_validation_raises_fastapi_422(body: bytes) -> None:
    with pytest.raises(RequestValidationError) as exc_info:
        await request_payload(_request(body), "chat/completions")
    assert exc_info.value.body == body
    assert exc_info.value.errors()[0]["loc"][0] == "body"


@pytest.mark.parametrize(
    "body",
    [
        gzip.compress(b'{"model":"m","messages":[]}'),
        b"\xff\xfe not utf-8",
        # Well-formed JSON with a non-UTF-8 string: pydantic rejects it too,
        # so the success path can skip decoding.
        b'{"model":"m","messages":[{"role":"user","content":"\xff"}]}',
    ],
)
def test_non_utf8_body_returns_422_not_500(body: bytes) -> None:
    # FastAPI's 422 handler .decode()s bytes inputs; a non-UTF-8 body (seen
    # in prod as gzip-compressed bodies) used to crash it into a 500.
    app = FastAPI()

    @app.post("/{endpoint:path}")
    async def view(request: Request, endpoint: str) -> dict[str, str]:
        await request_payload(request, endpoint)
        return {}

    response = TestClient(app).post(
        "/chat/completions",
        content=body,
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422
    [error] = response.json()["detail"]
    assert error == {
        "type": "string_unicode",
        "loc": ["body"],
        "msg": "Request body is not valid UTF-8 text",
    }


@pytest.mark.parametrize("endpoint", sorted(_NON_IDEMPOTENT))
async def test_non_idempotent_protocols_reject_streaming(endpoint: str) -> None:
    body = json.dumps({"model": "m", "stream": True}).encode()
    with pytest.raises(RequestValidationError):
        await request_payload(_request(body), endpoint)


def test_typed_payloads_have_usage_parsers() -> None:
    # A typed (LLM) endpoint without a usage parser records zero tokens, so
    # usage limits and analytics would silently undercount it.
    missing = set(PAYLOAD_SCHEMAS) - set(USAGE_PARSERS)
    assert not missing, f"Typed endpoints missing usage parsers: {sorted(missing)}"


def test_live_manifest_protocols_have_adapter_coverage() -> None:
    advertised: set[str] = set()
    for path in Path(__file__).parent.joinpath("live", "manifests").rglob("*.yaml"):
        for doc in yaml.safe_load_all(path.read_text()):
            if isinstance(doc, dict) and doc.get("kind") == "Model":
                advertised.update(
                    (doc.get("spec") or {}).get("supported_endpoints", [])
                )

    tested = {endpoint for endpoint, _, _ in _PROTOCOLS}
    missing = advertised - tested
    assert not missing, f"Live model endpoints missing adapter tests: {sorted(missing)}"


def test_dynamic_routes_document_paths_and_json_bodies() -> None:
    app = FastAPI()
    app.include_router(router)
    app.include_router(v1_router)
    paths = app.openapi()["paths"]

    for path in (
        "/federated/v1/{endpoint}",
        "/deployments/{deployment_slug}/v1/{endpoint}",
        "/resource_server/{cluster}/{framework}/v1/{endpoint}",
    ):
        operation = paths[path]["post"]
        endpoint = next(p for p in operation["parameters"] if p["name"] == "endpoint")
        assert endpoint["in"] == "path" and endpoint["required"] is True
        assert "may contain slashes" in endpoint["description"]
        assert operation["requestBody"]["required"] is True
        schema = operation["requestBody"]["content"]["application/json"]["schema"]
        assert schema["type"] == "object"
        assert (
            "other supported endpoints pass backend-specific" in schema["description"]
        )
