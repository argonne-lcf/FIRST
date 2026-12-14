from typing import cast

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from first_common.schema.auth import UserAuthEvent

from ...api_paths import API_PREFIX
from ..dependencies import AuthUser, get_auth_user
from ..router_config_manager import RouterConfigManager
from . import catalog, inference, staging, v1_compat

# Allows public access:
anon = APIRouter()

# Requires authentication:
auth = APIRouter(dependencies=[Depends(get_auth_user)])

# There are no admin routes here: the admin API (control plane, full catalog,
# admin console) is served only by the loopback-only control server; see
# controllers/control_server.py.


# Bare /health is for on-host probes (container, health alerter); NGINX publishes
# only the prefixed one.
@anon.get("/health", include_in_schema=False)
@anon.get(f"{API_PREFIX}/health")
async def health(request: Request) -> JSONResponse:
    """Health probe: 503 with a short public-safe reason when degraded."""
    manager = cast(RouterConfigManager, request.app.state.router_config_manager)
    if problem := manager.health_problem:
        return JSONResponse({"status": "degraded", "detail": problem}, status_code=503)
    return JSONResponse({"status": "ok"})


# The public V2 API: every router here is served under /api.
api = APIRouter(prefix=API_PREFIX)


@api.get("/whoami", response_model=UserAuthEvent)
async def whoami(user: AuthUser) -> UserAuthEvent:
    """Return the authenticated caller's identity."""
    return user


api.include_router(catalog.router)
api.include_router(inference.router)
api.include_router(staging.router)
auth.include_router(api)

# Temporary V1 (/resource_server) compatibility shim.
anon.include_router(v1_compat.anon_router)
auth.include_router(v1_compat.router)
