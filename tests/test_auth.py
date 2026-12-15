"""
Auth-gating tests for the public, authenticated, and admin API routes.

Globus is mocked at the network boundary (see ``mock_globus``), so these tests
exercise the auth logic end to end.
"""

import asyncio
from typing import Any

import httpx
import pytest

from first_gateway.apiserver.api import app

from .fixtures import auth as auth_fixtures
from .fixtures.auth import ADMIN_TOKEN, INVALID_TOKEN, USER_TOKEN, auth_header


@pytest.mark.parametrize("path", ["/health", "/api/health"])
async def test_health_is_public(client: httpx.AsyncClient, path: str) -> None:
    resp = await client.get(path)
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


async def test_health_reports_router_config_failure(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = app.state.router_config_manager
    monkeypatch.setattr(manager, "_apply_failed", True)
    resp = await client.get("/health")
    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "detail": "RouterConfig failed to apply",
    }


@pytest.mark.parametrize("token", [ADMIN_TOKEN, USER_TOKEN])
async def test_health_open_to_authenticated_users_too(
    client: httpx.AsyncClient, token: str
) -> None:
    resp = await client.get("/health", headers=auth_header(token))
    assert resp.status_code == 200


async def test_whoami_rejects_missing_credentials(client: httpx.AsyncClient) -> None:
    resp = await client.get("/api/whoami")
    assert resp.status_code == 401


async def test_whoami_rejects_invalid_token(client: httpx.AsyncClient) -> None:
    resp = await client.get("/api/whoami", headers=auth_header(INVALID_TOKEN))
    assert resp.status_code == 401


@pytest.mark.parametrize(
    ("token", "username"),
    [(ADMIN_TOKEN, "admin@anl.gov"), (USER_TOKEN, "user@anl.gov")],
)
async def test_whoami_returns_identity_for_authenticated_users(
    client: httpx.AsyncClient, token: str, username: str
) -> None:
    resp = await client.get("/api/whoami", headers=auth_header(token))
    assert resp.status_code == 200
    assert resp.json()["username"] == username


@pytest.mark.parametrize("path", ["/api/whoami", "/resource_server/whoami"])
async def test_each_request_authenticates_independently(
    client: httpx.AsyncClient, path: str
) -> None:
    """No identity carries over between requests. The test client shares one
    lifespan state dict across requests, so per-request auth state kept there
    would leak here."""
    ok = await client.get(path, headers=auth_header(USER_TOKEN))
    assert ok.status_code == 200
    assert ok.json()["username"] == "user@anl.gov"

    assert (
        await client.get(path, headers=auth_header(INVALID_TOKEN))
    ).status_code == 401
    assert (await client.get(path)).status_code == 401

    admin = await client.get(path, headers=auth_header(ADMIN_TOKEN))
    assert admin.status_code == 200
    assert admin.json()["username"] == "admin@anl.gov"


async def test_clusters_rejects_missing_credentials(
    client: httpx.AsyncClient,
) -> None:
    resp = await client.get("/api/catalog/v1/clusters")
    assert resp.status_code == 401


async def test_plan_forbidden_for_non_admin(
    control_client: httpx.AsyncClient,
) -> None:
    # Authenticated, but not in the admin group -> 403 from check_permission.
    resp = await control_client.post(
        "/control/v1/plan", headers=auth_header(USER_TOKEN)
    )
    assert resp.status_code == 403

    resp = await control_client.post(
        "/control/v1/apply", headers=auth_header(USER_TOKEN)
    )
    assert resp.status_code == 403


async def test_admin_catalog_forbidden_for_non_admin(
    control_client: httpx.AsyncClient,
) -> None:
    for path in ("/catalog/v1/clusters", "/catalog/v1/system-health", "/whoami"):
        assert (await control_client.get(path)).status_code == 401
        resp = await control_client.get(path, headers=auth_header(USER_TOKEN))
        assert resp.status_code == 403, path


async def test_admin_whoami_on_control_server(
    control_client: httpx.AsyncClient,
) -> None:
    resp = await control_client.get("/whoami", headers=auth_header(ADMIN_TOKEN))
    assert resp.status_code == 200
    assert resp.json()["username"] == "admin@anl.gov"


@pytest.mark.parametrize("token", [ADMIN_TOKEN, USER_TOKEN])
async def test_clusters_allowed_for_any_user(
    client: httpx.AsyncClient, token: str
) -> None:
    resp = await client.get("/api/catalog/v1/clusters", headers=auth_header(token))
    assert resp.status_code == 200
    assert resp.json() == []


async def test_failed_introspection_does_not_overwrite_valid_cache(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Two requests with the same token miss the cache together.  The first one's
    Globus Groups call fails slowly; the second succeeds and caches a valid
    result first.  The late failure must not replace that entry with a 60 s
    error, or the user would get 401s until it expires.
    """
    import threading

    import globus_sdk

    real_get_my_groups = globus_sdk.GroupsClient.get_my_groups
    entered, release = threading.Event(), threading.Event()
    calls = 0
    lock = threading.Lock()

    def flaky_get_my_groups(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        with lock:
            calls += 1
            first = calls == 1
        if first:
            entered.set()
            release.wait(timeout=10)
            raise globus_sdk.GlobusConnectionError(
                "ConnectionError on request", ConnectionError()
            )
        return real_get_my_groups(self, *args, **kwargs)

    monkeypatch.setattr(globus_sdk.GroupsClient, "get_my_groups", flaky_get_my_groups)

    slow = asyncio.create_task(
        client.get("/api/whoami", headers=auth_header(USER_TOKEN))
    )
    assert await asyncio.to_thread(entered.wait, 10)

    # The second request succeeds and caches a valid result.
    assert (
        await client.get("/api/whoami", headers=auth_header(USER_TOKEN))
    ).status_code == 200

    # The first request now fails, and fails closed.
    release.set()
    assert (await slow).status_code == 401

    # The valid cache entry survived the late failure.
    resp = await client.get("/api/whoami", headers=auth_header(USER_TOKEN))
    assert resp.status_code == 200
    assert calls == 2


def _patch_authentication(
    monkeypatch: pytest.MonkeyPatch, **fields: Any
) -> list[dict[str, Any]]:
    """Add ``fields`` to the session's authentication record; returns the
    introspection payloads served, one per call to Globus."""
    real_introspection = auth_fixtures._introspection
    served: list[dict[str, Any]] = []

    def patched(user: dict[str, Any]) -> dict[str, Any]:
        payload = real_introspection(user)
        payload["session_info"]["authentications"][user["sub"]].update(fields)
        served.append(payload)
        return payload

    monkeypatch.setattr(auth_fixtures, "_introspection", patched)
    return served


@pytest.mark.parametrize("amr", ["pwd", ["pwd", "mfa"], None])
async def test_accepts_any_amr_shape(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch, amr: Any
) -> None:
    """Some IdPs send ``amr`` as a bare string rather than a list."""
    served = _patch_authentication(monkeypatch, amr=amr)
    # The second request reads the result back from the cache.
    for _ in range(2):
        resp = await client.get("/api/whoami", headers=auth_header(USER_TOKEN))
        assert resp.status_code == 200
    assert len(served) == 1


async def test_malformed_introspection_is_a_cached_401(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    An unexpected Globus response is a 401, not a 500, and is cached so client
    retries do not hit Globus each time.  The log names the field, not its value.
    """
    served = _patch_authentication(monkeypatch, auth_time="secret-value")
    logged: list[str] = []
    monkeypatch.setattr("first_gateway.apiserver.auth.log.error", logged.append)
    for _ in range(2):
        resp = await client.get("/api/whoami", headers=auth_header(USER_TOKEN))
        assert resp.status_code == 401
        assert "unexpected format" in resp.json()["error"]["message"]
    assert len(served) == 1
    assert len(logged) == 1
    assert "auth_time: int_parsing" in logged[0]
    assert "secret-value" not in logged[0]
