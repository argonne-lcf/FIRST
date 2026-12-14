"""Native and V1-compatibility routes for unary SystemOne inference."""

import json

import httpx
import pytest
from aiohttp import web

from first_gateway.apiserver.api import app
from first_gateway.apiserver.inference import DEPLOYMENT_HEADER
from first_gateway.database.redis.router_config import (
    BackendConfig,
    DeploymentConfig,
    ModelConfig,
    RouterConfig,
)

from .fixtures import backend
from .fixtures.auth import USER_TOKEN, auth_header

pytestmark = pytest.mark.usefixtures("stop_backends")

_MODEL = "example/decision-model"
_DEPLOYMENT = "tara/example/decision-model"
_BACKEND_ID = "static_deployment/tara~example~decision-model"
_PATHS = (
    "/api/federated/v1/systemone",
    "/api/deployments/tara~example~decision-model/v1/systemone",
    "/resource_server/tara/api/v1/systemone",
)
_QUESTIONS = {"urgent": {"type": "noul", "instructions": "Is this urgent?"}}


def _request(model: str = "decision-model") -> dict[str, object]:
    return {"model": model, "state": {"ticket": "down"}, "questions": _QUESTIONS}


def _seed_config(
    *, supported: list[str] | None = None, backends: bool = True, acl: bool = False
) -> None:
    deployment = DeploymentConfig(
        kind="static",
        name=_DEPLOYMENT,
        cluster_name="tara",
        router_params={},  # type: ignore[arg-type]
        prometheus_metrics_path=None,
        prometheus_scrape_interval_sec=30,
        backends=(
            [
                BackendConfig(
                    id=_BACKEND_ID,
                    model_url="http://backend.invalid/v1",
                    backend_model_name="decision-backend",
                    api_key=None,
                )
            ]
            if backends
            else []
        ),
    )
    app.state.router_config_manager._current = RouterConfig(
        version=1,
        models=[
            ModelConfig(
                name=_MODEL,
                aliases=["decision-model"],
                allowed_groups=["restricted"] if acl else [],
                allowed_domains=[],
                supported_endpoints=supported or ["systemone"],
                usage_limits={},  # type: ignore[arg-type]
                overload={},  # type: ignore[arg-type]
                deployments=[deployment],
            )
        ],
    )


async def _inject_backend(handler: backend.Handler) -> None:
    app.state.backend_client_manager._clients[
        _BACKEND_ID
    ] = await backend.serve_backend(handler)


@pytest.mark.parametrize("path", _PATHS)
async def test_systemone_routes_preserve_payload_and_response_bytes(
    client: httpx.AsyncClient, path: str
) -> None:
    raw = (
        b'{"model":"decision-backend","answers":{"urgent":{"type":"noul",'
        b'"noul":0.9}},  "usage":{"input_tokens":17,"output_tokens":0}}'
    )
    seen: list[tuple[str, dict[str, object]]] = []

    async def upstream(request: web.Request) -> web.StreamResponse:
        seen.append((request.path, await request.json()))
        return web.Response(body=raw, content_type="application/json")

    _seed_config()
    await _inject_backend(upstream)
    images = ["data:image/png;base64,AAAA"]
    response = await client.post(
        path,
        json=_request() | {"images": images, "media_kwargs": {"detail": "high"}},
        headers=auth_header(USER_TOKEN),
    )

    assert response.status_code == 200, response.text
    assert response.content == raw
    assert response.headers[DEPLOYMENT_HEADER] == _DEPLOYMENT
    assert seen == [
        (
            "/v1/systemone",
            {
                "model": "decision-backend",
                "state": {"ticket": "down"},
                "questions": _QUESTIONS,
                "images": images,
                "media_kwargs": {"detail": "high"},
            },
        )
    ]
    assert json.loads(response.content)["usage"] == {
        "input_tokens": 17,
        "output_tokens": 0,
    }


@pytest.mark.parametrize("path", _PATHS)
async def test_systemone_routes_require_auth(
    client: httpx.AsyncClient, path: str
) -> None:
    _seed_config()
    assert (await client.post(path, json=_request())).status_code == 401


async def test_systemone_enforces_model_acl(client: httpx.AsyncClient) -> None:
    _seed_config(acl=True)
    response = await client.post(
        "/api/federated/v1/systemone",
        json=_request(),
        headers=auth_header(USER_TOKEN),
    )
    assert response.status_code == 403


async def test_systemone_rejects_unknown_model(client: httpx.AsyncClient) -> None:
    _seed_config()
    response = await client.post(
        "/api/federated/v1/systemone",
        json=_request("arbitrary/model-name"),
        headers=auth_header(USER_TOKEN),
    )
    assert response.status_code == 404
    assert "does not exist" in response.json()["error"]["message"]


async def test_systemone_enforces_supported_endpoints(
    client: httpx.AsyncClient,
) -> None:
    _seed_config(supported=["chat/completions"])
    response = await client.post(
        "/api/federated/v1/systemone",
        json=_request(),
        headers=auth_header(USER_TOKEN),
    )
    assert response.status_code == 400
    assert "not supported" in response.json()["error"]["message"]


async def test_systemone_rejects_streaming(client: httpx.AsyncClient) -> None:
    _seed_config()
    response = await client.post(
        "/api/federated/v1/systemone",
        json=_request() | {"stream": True},
        headers=auth_header(USER_TOKEN),
    )
    assert response.status_code == 422


async def test_systemone_backend_4xx_keeps_status_and_deployment(
    client: httpx.AsyncClient,
) -> None:
    _seed_config()
    await _inject_backend(backend.respond(400, text="Backend rejected the question"))
    response = await client.post(
        "/api/federated/v1/systemone",
        json=_request(),
        headers=auth_header(USER_TOKEN),
    )
    assert response.status_code == 400
    assert "Backend rejected the question" in response.json()["error"]["message"]
    assert response.headers[DEPLOYMENT_HEADER] == _DEPLOYMENT


@pytest.mark.parametrize("path", _PATHS)
async def test_systemone_cold_start_records_capacity_demand(
    client: httpx.AsyncClient, path: str
) -> None:
    _seed_config(backends=False)
    repo = app.state.client_state.redis_repo
    before = (await repo.get_model_runtime(_MODEL)).capacity_rejects_total
    response = await client.post(path, json=_request(), headers=auth_header(USER_TOKEN))
    assert response.status_code == 503, response.text
    assert response.json()["error"]["info"]["reject_reason"] == "capacity:no_candidates"
    assert (await repo.get_model_runtime(_MODEL)).capacity_rejects_total == before + 1
