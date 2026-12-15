"""Dynamic route selection and validation for inference payloads."""

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError

from first_common.schema.endpoints.base import BasePayload
from first_common.schema.endpoints.generic import GenericEndpointPayload
from first_common.schema.endpoints.llm import (
    AnthropicMessagesPayload,
    OpenAIChatCompletionsPayload,
    OpenAIEmbeddingsPayload,
    OpenAIResponsesPayload,
)
from first_gateway.apiserver.payloads import request_payload
from first_gateway.apiserver.routes.inference import router
from first_gateway.apiserver.routes.v1_compat import router as v1_router

_PROTOCOLS = (
    ("chat/completions", {"model": "m", "messages": []}, OpenAIChatCompletionsPayload),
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
_SUPPORTED = {endpoint for endpoint, _, _ in _PROTOCOLS} | {"image/process"}
_NON_IDEMPOTENT = {"tasks", "promptable-segmentation", "segmentation", "triton-rpc"}


def _request(body: bytes) -> Request:
    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    return Request({"type": "http", "method": "POST", "headers": []}, receive)


def test_payloads_require_fixed_endpoint() -> None:
    with pytest.raises(TypeError, match="non-empty `endpoint`"):

        class MissingEndpointPayload(BasePayload):
            pass


@pytest.mark.parametrize(("endpoint", "body", "schema"), _PROTOCOLS)
async def test_endpoint_selects_typed_or_generic_payload(
    endpoint: str, body: dict[str, Any], schema: type[Any]
) -> None:
    payload = await request_payload(
        _request(json.dumps(body).encode()), endpoint, supported_endpoints=_SUPPORTED
    )
    assert type(payload) is schema
    assert payload.endpoint == endpoint
    assert payload.retry_read_timeout is (endpoint not in _NON_IDEMPOTENT)


@pytest.mark.parametrize(("endpoint", "body", "schema"), _PROTOCOLS)
async def test_trailing_slash_uses_same_payload(
    endpoint: str, body: dict[str, Any], schema: type[Any]
) -> None:
    payload = await request_payload(
        _request(json.dumps(body).encode()),
        f"{endpoint}/",
        supported_endpoints=_SUPPORTED,
    )
    assert type(payload) is schema
    assert payload.endpoint == endpoint


async def test_catalog_declared_unregistered_endpoint_uses_generic_payload() -> None:
    body = b'{"model":"m","blob":"AAAA","endpoint":"ignored"}'
    payload = await request_payload(
        _request(body), "image/process", supported_endpoints={"image/process"}
    )
    assert type(payload) is GenericEndpointPayload
    assert payload.endpoint == "image/process"
    assert payload.model_dump()["blob"] == "AAAA"
    assert payload.retry_read_timeout is False


@pytest.mark.parametrize("endpoint", ["image/process", "tasks"])
async def test_undeclared_generic_endpoint_returns_404_before_body(
    endpoint: str,
) -> None:
    async def fail_receive() -> dict[str, Any]:
        raise AssertionError("Undeclared endpoints must not read the body")

    request = Request({"type": "http", "method": "POST", "headers": []}, fail_receive)
    with pytest.raises(HTTPException) as exc_info:
        await request_payload(request, endpoint, supported_endpoints=set())
    assert exc_info.value.status_code == 404


@pytest.mark.parametrize("body", [b"{", b"[]", b'{"model":"m"}'])
async def test_dynamic_validation_raises_fastapi_422(body: bytes) -> None:
    with pytest.raises(RequestValidationError) as exc_info:
        await request_payload(
            _request(body), "chat/completions", supported_endpoints=set()
        )
    assert exc_info.value.body == body
    assert exc_info.value.errors()[0]["loc"][0] == "body"


@pytest.mark.parametrize("endpoint", sorted(_NON_IDEMPOTENT))
async def test_non_idempotent_protocols_reject_streaming(endpoint: str) -> None:
    body = json.dumps({"model": "m", "stream": True}).encode()
    with pytest.raises(RequestValidationError):
        await request_payload(_request(body), endpoint, supported_endpoints=_SUPPORTED)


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
