from fastapi import APIRouter, Path, Request
from fastapi.responses import Response

from first_common.schema.auth import UserAuthEvent
from first_common.schema.endpoints.models import (
    ModelInfo,
    ModelListResponse,
    api_protocols,
)

from ...database.redis.router_config import ModelConfig, RouterConfig
from ...services.orchestration import get_name_from_slug
from ..auth import user_can_access_group
from ..dependencies import AuthUser, RouterConfigDep
from ..inference import InferenceServiceDep
from ..payloads import (
    ENDPOINT_PATH_DESCRIPTION,
    INFERENCE_OPENAPI_EXTRA,
    request_payload,
)

federated_router = APIRouter(prefix="/federated/v1")
deployment_router = APIRouter(prefix="/deployments/{deployment_slug}/v1")


def _model_info(model: ModelConfig) -> ModelInfo:
    return ModelInfo(
        id=model.name,
        created_at=model.created_at,
        display_name=model.display_name or model.name,
        # supported_endpoints is authoritative: the gateway enforces it.
        capabilities={
            **model.capabilities,
            "api_protocols": api_protocols(model.supported_endpoints),
        },
        max_tokens=model.max_model_len,
        max_model_len=model.max_model_len,
    )


def _visible_models(config: RouterConfig, user: UserAuthEvent) -> list[ModelConfig]:
    """Models the caller may use; retired tombstones are never listed."""
    return [
        m for m in config.models if not m.retired and user_can_access_group(user, m)
    ]


# --- Federated routes: backend chosen via `model` in the request body. -------


@federated_router.post(
    "/{endpoint:path}", response_model=None, openapi_extra=INFERENCE_OPENAPI_EXTRA
)
async def federated_inference(
    request: Request,
    inference: InferenceServiceDep,
    config: RouterConfigDep,
    endpoint: str = Path(description=ENDPOINT_PATH_DESCRIPTION),
) -> Response:
    payload = await request_payload(
        request,
        endpoint,
        supported_endpoints={
            protocol
            for model in config.models
            for protocol in model.supported_endpoints
        },
    )
    return await inference.submit_inference(payload)


@federated_router.get("/models", response_model=ModelListResponse)
async def list_models(config: RouterConfigDep, user: AuthUser) -> ModelListResponse:
    return ModelListResponse(
        data=[_model_info(m) for m in _visible_models(config, user)]
    )


# --- Deployment-scoped routes: backend pinned to a single deployment. ---------


@deployment_router.post(
    "/{endpoint:path}", response_model=None, openapi_extra=INFERENCE_OPENAPI_EXTRA
)
async def deployment_inference(
    deployment_slug: str,
    request: Request,
    inference: InferenceServiceDep,
    config: RouterConfigDep,
    endpoint: str = Path(description=ENDPOINT_PATH_DESCRIPTION),
) -> Response:
    payload = await request_payload(
        request,
        endpoint,
        supported_endpoints={
            protocol
            for model in config.models
            for protocol in model.supported_endpoints
        },
    )
    return await inference.submit_inference(
        payload, deployment_name=get_name_from_slug(deployment_slug)
    )


@deployment_router.get("/models", response_model=ModelListResponse)
async def list_deployment_models(
    deployment_slug: str, config: RouterConfigDep, user: AuthUser
) -> ModelListResponse:
    """List the model served by this deployment (visible to the caller)."""
    deployment_name = get_name_from_slug(deployment_slug)
    return ModelListResponse(
        data=[
            _model_info(m)
            for m in _visible_models(config, user)
            if any(d.name == deployment_name for d in m.deployments)
        ]
    )


router = APIRouter()
router.include_router(federated_router)
router.include_router(deployment_router)
