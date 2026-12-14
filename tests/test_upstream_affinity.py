"""StaticDeployment affinity compatibility; synthetic identities/secrets only."""

from typing import Any, cast

import pytest
from aiohttp import web
from pydantic import ValidationError

from first_common.schema.endpoints.llm import (
    AnthropicMessagesPayload,
    OpenAIChatCompletionsPayload,
)
from first_common.schema.types import SecretRef, UpstreamAffinityPolicy
from first_common.upstream_affinity import (
    UpstreamAffinityConfigurationError,
    apply_to_payload,
    derive_affinity_key,
    derive_cache_salt,
    validate_session_id,
)
from first_gateway.apiserver.inference import InferenceService
from first_gateway.database.redis.router_config import (
    BackendConfig,
    RouterConfig,
)

from .fixtures import backend as fake
from .test_backend_client_manager import _config, _service

SECRET = "unit-test-only-32-byte-secret-value"
POLICY = UpstreamAffinityPolicy(
    compatibility="minerva-v1",
    header_name="X-Upstream-Affinity",
    secret_ref=SecretRef("env_var://FIRST_UPSTREAM_KEY_AFFINITY_TEST"),
    cache_salt=True,
)

AFFINITY_DEFAULT = "vsJgl4dDdHI2fyGMu4n6qaleWYtnjqLi1sPtVVwJnmU"
AFFINITY_SESSION = "oXhvqCIfGWFQB2C2szJLfHoFx5dBEH7r3j3mtAwr7lQ"
SALT = "ZQrsbD8jsMDmUPvm6wNeGBRd_-cWnh6dCejaVMReW_A"


def test_v1_exact_hmac_compatibility_vectors() -> None:
    secret = SECRET.encode()
    assert (
        derive_affinity_key(secret, "user-uuid", "example-model", None)
        == AFFINITY_DEFAULT
    )
    assert (
        derive_affinity_key(secret, "user-uuid", "example-model", "conversation-42")
        == AFFINITY_SESSION
    )
    assert derive_cache_salt(secret, "user-uuid", "example-model") == SALT


def test_policy_secret_is_only_an_environment_handle() -> None:
    assert SECRET not in POLICY.model_dump_json()
    assert SECRET not in repr(POLICY)
    for field, value in (
        ("secret_ref", "file:///this/could/read/any/mounted/file"),
        ("header_name", "Authorization"),
        ("header_name", "X-ALCF-Session-ID"),
        ("header_name", "X-Really-Long" + "x" * 127),
    ):
        with pytest.raises(ValidationError):
            UpstreamAffinityPolicy.model_validate({**POLICY.model_dump(), field: value})


def test_protocol_aware_overwrite_and_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRST_UPSTREAM_KEY_AFFINITY_TEST", SECRET)
    source: dict[str, object] = {
        "model": "upstream-alias",
        "cache_salt": "caller-controlled",
    }
    payload, headers = apply_to_payload(
        source,
        "chat/completions",
        POLICY,
        "user-uuid",
        "example-model",
        "conversation-42",
    )
    assert headers == {"X-Upstream-Affinity": AFFINITY_SESSION}
    assert payload["cache_salt"] == SALT
    assert source["cache_salt"] == "caller-controlled"
    assert payload["model"] == "upstream-alias"
    for endpoint in ("messages", "complementary/other"):
        result, _ = apply_to_payload(
            source, endpoint, POLICY, "user-uuid", "example-model", None
        )
        assert "cache_salt" not in result
    untouched, no_headers = apply_to_payload(
        source, "messages", None, "user-uuid", "example-model", None
    )
    assert untouched == source and not no_headers


def test_users_models_and_sessions_have_isolated_cache_domains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRST_UPSTREAM_KEY_AFFINITY_TEST", SECRET)
    output = {
        (user, model, session): apply_to_payload(
            {}, "chat/completions", POLICY, user, model, session
        )
        for user in ("user-a", "user-b")
        for model in ("model-a", "model-b")
        for session in (None, "shared-session")
    }
    assert len({h["X-Upstream-Affinity"] for _, h in output.values()}) == 8
    assert len({p["cache_salt"] for p, _ in output.values()}) == 4


def test_invalid_sessions_are_rejected_without_echoing_raw_value() -> None:
    assert validate_session_id(None) is None
    assert validate_session_id("") is None
    assert validate_session_id("conversation.branch-42") == "conversation.branch-42"
    for invalid in ("contains space", "bad\nsession", "non-ascii-β", "a" * 129):
        with pytest.raises(ValueError, match="visible ASCII") as error:
            validate_session_id(invalid)
        assert invalid not in str(error.value)


def test_bad_secrets_fail_closed_and_never_expose_the_value(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv("FIRST_UPSTREAM_KEY_AFFINITY_TEST", raising=False)
    with pytest.raises(UpstreamAffinityConfigurationError) as error:
        apply_to_payload({}, "chat/completions", POLICY, "user", "model", None)
    assert "FIRST_UPSTREAM_KEY" not in str(error.value)
    monkeypatch.setenv("FIRST_UPSTREAM_KEY_AFFINITY_TEST", "too-short-sentinel")
    with pytest.raises(UpstreamAffinityConfigurationError) as error:
        apply_to_payload({}, "chat/completions", POLICY, "user", "model", None)
    assert "too-short-sentinel" not in str(error.value)
    assert "too-short-sentinel" not in caplog.text


def test_redis_router_config_has_no_resolved_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRST_UPSTREAM_KEY_AFFINITY_TEST", SECRET)
    backend = BackendConfig(
        id="static_deployment/23",
        model_url="https://gateway.invalid/models/example",
        backend_model_name="example",
        api_key=None,
        upstream_affinity=POLICY,
    )
    config = RouterConfig(version=1)
    document = config.model_dump_json() + backend.model_dump_json()
    assert SECRET not in document
    assert "env_var://FIRST_UPSTREAM_KEY_AFFINITY_TEST" in document
    assert "X-Upstream-Affinity" in document


def test_unopted_backend_keeps_legacy_invalid_session_and_payload_behavior() -> None:
    service = cast(Any, InferenceService.__new__(InferenceService))
    service.session_id = "not valid under the opted-in policy"
    service._logical_model = "example-model"
    backend = BackendConfig(
        id="static_deployment/unrelated",
        model_url="https://unrelated.invalid/models/example",
        backend_model_name="example",
        api_key=None,
    )
    payload: dict[str, Any] = {"cache_salt": "legacy-passthrough"}
    outgoing, headers = service._apply_affinity(cast(Any, None), backend, payload)
    assert outgoing == payload and not headers


@pytest.mark.usefixtures("stop_backends")
async def test_real_unary_streaming_and_messages_forwarding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRST_UPSTREAM_KEY_AFFINITY_TEST", SECRET)
    observed: list[tuple[str, dict[str, Any], str | None]] = []

    async def upstream(request: web.Request) -> web.StreamResponse:
        payload = await request.json()
        observed.append((request.path, payload, request.headers.get("X-Upstream-Affinity")))
        if payload.get("stream"):
            return await fake.stream([b"data: [DONE]\n\n"])(request)
        return web.json_response({})

    client = await fake.serve_backend(upstream)
    service = _service(monkeypatch)
    service._logical_model = "example-model"
    service.session_id = "conversation-42"
    configuration = _config("https://backend.example/v1")
    model = configuration.models[0]
    deployment = model.deployments[0]
    backend = deployment.backends[0].model_copy(update={"upstream_affinity": POLICY})

    unary = OpenAIChatCompletionsPayload(
        model="m", messages=[], cache_salt="caller-controlled"  # type: ignore[call-arg]
    )
    await service._handle_unary(client, unary, model, deployment, backend)
    stream = OpenAIChatCompletionsPayload(
        model="m", messages=[], stream=True, cache_salt="caller-controlled"  # type: ignore[call-arg]
    )
    response = await service._handle_streaming(client, stream, model, deployment, backend)
    _ = [chunk async for chunk in response.body_iterator]
    messages = AnthropicMessagesPayload(
        model="m", messages=[], max_tokens=8, cache_salt="caller-controlled"  # type: ignore[call-arg]
    )
    await service._handle_unary(client, messages, model, deployment, backend)

    assert [row[0] for row in observed] == [
        "/v1/chat/completions", "/v1/chat/completions", "/v1/messages"
    ]
    assert [row[2] for row in observed] == [AFFINITY_SESSION] * 3
    assert [row[1].get("cache_salt") for row in observed] == [SALT, SALT, None]
    assert observed[1][1]["stream"] is True

    unrelated = deployment.backends[0]
    before = len(observed)
    await service._handle_unary(client, messages, model, deployment, unrelated)
    assert observed[before][1]["cache_salt"] == "caller-controlled"
    assert observed[before][2] is None
