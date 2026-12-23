"""alcf-ai agent configuration: opencode, pi, codex."""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import click
import httpx
import pytest
import tomlkit
import typer
from typer.testing import CliRunner

import alcf_ai.cli as cli_module
from alcf_ai import InferenceClient
from alcf_ai.agent import (
    _AUTO_APPROVE_OVERWRITES,
    AGENT_ENDPOINTS,
    CONFIGURATORS,
    AgentModel,
    ConfigLoadError,
    ModelCapabilities,
    _write_toml,
    build_codex_catalog,
    codex_launch,
    configure_claude,
    configure_codex,
    configure_opencode,
    configure_pi,
    opencode_v2_model_entry,
    pi_model_entry,
    select_models,
    token_helper_command,
)
from alcf_ai.cli import cli
from first_common.schema.resources.read import ModelPublic

from .fixtures.alcf_ai import CATALOG_MODELS, FakeGateway
from .fixtures.alcf_ai import model as catalog_model

BASE_URL = "http://gateway.test/api/"


@pytest.fixture(autouse=True)
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("ALCF_AI_MODEL", raising=False)
    monkeypatch.delenv("ALCF_SESSION_ID", raising=False)
    monkeypatch.delenv("ANTHROPIC_CUSTOM_HEADERS", raising=False)
    return tmp_path


@pytest.fixture(autouse=True)
def approve_direct_overwrites() -> Iterator[None]:
    """Direct configurator tests exercise backups, not interactive prompts."""
    approval = _AUTO_APPROVE_OVERWRITES.set(True)
    try:
        yield
    finally:
        _AUTO_APPROVE_OVERWRITES.reset(approval)


@pytest.fixture(autouse=True)
def agent_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    # Don't depend on whichever opencode is installed on the test host.
    monkeypatch.setattr("alcf_ai.agent.opencode_version", lambda: "1.18.0")
    # Nor on the installed pi, nor on GitHub for the Codex catalog.
    monkeypatch.setattr("alcf_ai.agent.pi_version", lambda: "1.11.0")
    monkeypatch.setattr("alcf_ai.agent.fetch_codex_catalog", _fake_catalog)
    monkeypatch.delenv("XDG_CACHE_HOME", raising=False)


@pytest.fixture
def models() -> list[AgentModel]:
    return select_models([ModelPublic.model_validate(m) for m in CATALOG_MODELS], [])


def test_select_models_keeps_llms_and_filters_by_name_or_alias() -> None:
    summaries = [ModelPublic.model_validate(m) for m in CATALOG_MODELS]
    assert [m.id for m in select_models(summaries, [])] == [
        "google/gemma-4-31B-it",
        "openai/gpt-oss-120b",
    ]
    assert [m.id for m in select_models(summaries, ["gpt-oss-120b"])] == [
        "openai/gpt-oss-120b"
    ]
    with pytest.raises(ValueError, match="nope"):
        select_models(summaries, ["nope"])


def test_select_models_orders_by_names_and_filters_endpoints() -> None:
    summaries = [ModelPublic.model_validate(m) for m in CATALOG_MODELS]
    assert [
        m.id
        for m in select_models(summaries, ["gpt-oss-120b", "google/gemma-4-31B-it"])
    ] == ["openai/gpt-oss-120b", "google/gemma-4-31B-it"]
    assert [m.id for m in select_models(summaries, [], AGENT_ENDPOINTS["claude"])] == [
        "openai/gpt-oss-120b"
    ]


def test_configure_opencode_merges_into_existing_config(
    home: Path,
    models: list[AgentModel],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALCF_SESSION_ID", "legacy-must-not-be-used")
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"theme": "dark", "provider": {"other": {}}}))

    assert configure_opencode(BASE_URL, "tok", models) == path
    config = json.loads(path.read_text())
    assert config["theme"] == "dark" and "other" in config["provider"]
    assert config["model"] == ("alcf-inference-service-federated/google/gemma-4-31B-it")

    provider = config["provider"]["alcf-inference-service-federated"]
    assert provider["options"] == {
        "baseURL": "http://gateway.test/api/federated/v1",
        "apiKey": "tok",
    }
    gpt = provider["models"]["openai/gpt-oss-120b"]
    assert gpt["name"] == "GPT-OSS 120B"
    assert gpt["limit"] == {"context": 65536, "output": 0}
    assert gpt["tool_call"] is True and gpt["reasoning"] is True
    assert gpt["variants"] == {
        "low": {"reasoningEffort": "low"},
        "medium": {"reasoningEffort": "medium"},
        "high": {"reasoningEffort": "high"},
    }
    assert gpt["interleaved"] == {"field": "reasoning"}
    gemma = provider["models"]["google/gemma-4-31B-it"]
    assert gemma["limit"]["context"] == 131072 and "tool_call" not in gemma


HELPER = ["/opt/bin/alcf-tokens", "get-token", "inference"]


def test_configure_opencode_token_helper_installs_plugin(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "provider": {"alcf-inference-service": {}},
                "plugin": ["other-plugin", ["alcf-ai-opencode-plugin", {"old": 1}]],
            }
        )
    )

    configure_opencode(BASE_URL, "tok", models, token_helper=HELPER)
    config = json.loads(path.read_text())
    # The plugin only injects tokens for IDs with this prefix; the bare key an
    # earlier release wrote is dropped.
    assert list(config["provider"]) == ["alcf-inference-service-federated"]
    assert all(p.startswith("alcf-inference-service-") for p in config["provider"])
    options = config["provider"]["alcf-inference-service-federated"]["options"]
    assert options["apiKey"] == "alcf-ai-auto-refresh"
    assert config["plugin"] == [
        "other-plugin",
        ["alcf-ai-opencode-plugin", {"tokenHelper": HELPER}],
    ]

    # Without a helper, the token is embedded and the plugin entry removed.
    configure_opencode(BASE_URL, "tok", models)
    config = json.loads(path.read_text())
    assert (
        config["provider"]["alcf-inference-service-federated"]["options"]["apiKey"]
        == "tok"
    )
    assert config["plugin"] == ["other-plugin"]


def test_configure_opencode_custom_provider_id(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    existing = {"keep": True}
    path.write_text(
        json.dumps({"provider": {"alcf-inference-service-federated": existing}})
    )

    configure_opencode(
        BASE_URL, "tok", models, token_helper=HELPER, provider_id="custom.example"
    )
    config = json.loads(path.read_text())
    assert config["model"] == "custom.example/google/gemma-4-31B-it"
    assert config["provider"]["custom.example"]
    assert config["provider"]["alcf-inference-service-federated"] == existing
    assert config["plugin"] == [
        [
            "alcf-ai-opencode-plugin",
            {
                "tokenHelper": HELPER,
                "providerIdPattern": r"custom\.example",
            },
        ]
    ]


@pytest.mark.parametrize("version", ["1.18.0", "2.0.1"])
def test_configure_opencode_default_replacement_policy(
    home: Path, models: list[AgentModel], version: str
) -> None:
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "model": "other.example/keep",
                "theme": "dark",
                "provider": {"other": {"keep": True}},
                "providers": {"other": {"keep": True}},
            }
        )
    )

    configure_opencode(
        BASE_URL, "tok", models, version=version, provider_id="custom.example"
    )
    config = json.loads(path.read_text())
    assert config["model"] == "other.example/keep"
    assert config["theme"] == "dark"
    assert config["provider"]["other"] == {"keep": True}
    assert config["providers"]["other"] == {"keep": True}

    first = path.read_bytes()
    configure_opencode(
        BASE_URL, "tok", models, version=version, provider_id="custom.example"
    )
    assert path.read_bytes() == first

    configure_opencode(
        BASE_URL,
        "tok",
        models,
        version=version,
        provider_id="custom.example",
        replace_default=True,
    )
    config = json.loads(path.read_text())
    assert config["model"] == "custom.example/google/gemma-4-31B-it"
    assert config["theme"] == "dark"
    assert config["provider"]["other"] == {"keep": True}
    assert config["providers"]["other"] == {"keep": True}


def test_configure_pi_token_helper(home: Path, models: list[AgentModel]) -> None:
    helper = ["/path with space/alcf-ai", "auth", "get-access-token"]
    path = configure_pi(BASE_URL, "tok", models, token_helper=helper)
    provider = json.loads(path.read_text())["providers"]["alcf-inference-service"]
    assert provider["apiKey"] == "!'/path with space/alcf-ai' auth get-access-token"


@pytest.mark.parametrize(
    "version, uses_command",
    [("0.118.0", True), ("0.120.0-alpha.1", True), ("0.117.9", False)],
)
def test_configure_codex_token_helper(
    home: Path, models: list[AgentModel], version: str, uses_command: bool
) -> None:
    path = configure_codex(
        BASE_URL,
        "tok",
        models,
        token_helper=HELPER,
        version=version,
        profile=None,
        fetch_catalog=_fake_catalog,
    )
    provider = tomlkit.parse(path.read_text())["model_providers"][
        "alcf-inference-service"
    ]
    if uses_command:
        assert provider["auth"] == {"command": HELPER[0], "args": HELPER[1:]}
        assert "experimental_bearer_token" not in provider
    else:
        assert provider["experimental_bearer_token"] == "tok"
        assert "auth" not in provider


def test_configure_pi(
    home: Path, models: list[AgentModel], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ALCF_SESSION_ID", "legacy-must-not-be-used")
    path = configure_pi(BASE_URL, "tok", models)
    provider = json.loads(path.read_text())["providers"]["alcf-inference-service"]
    settings = json.loads(path.with_name("settings.json").read_text())
    assert settings["defaultProvider"] == "alcf-inference-service"
    assert settings["defaultModel"] == "google/gemma-4-31B-it"
    assert provider["baseUrl"] == "http://gateway.test/api/federated/v1"
    assert "headers" not in provider
    assert provider["compat"] == {
        "supportsDeveloperRole": False,
        "sendSessionAffinityHeaders": True,
        "sessionAffinityFormat": "openrouter",
    }
    by_id = {m["id"]: m for m in provider["models"]}
    assert by_id["openai/gpt-oss-120b"]["api"] == "openai-responses"
    assert by_id["openai/gpt-oss-120b"]["contextWindow"] == 65536
    assert by_id["openai/gpt-oss-120b"]["thinkingLevelMap"]["high"] == "high"
    assert by_id["openai/gpt-oss-120b"]["thinkingLevelMap"]["max"] is None
    assert by_id["google/gemma-4-31B-it"]["api"] == "openai-completions"


def test_configure_pi_avoids_responses_when_pi_sends_an_unusable_session_header(
    home: Path, models: list[AgentModel]
) -> None:
    """Before 0.80.7, only pi's Chat Completions requests carry a usable session."""
    path = configure_pi(BASE_URL, "tok", models, version="0.79.6")
    provider = json.loads(path.read_text())["providers"]["alcf-inference-service"]
    assert {m["api"] for m in provider["models"]} == {"openai-completions"}


def test_configure_pi_custom_provider_id(home: Path, models: list[AgentModel]) -> None:
    path = configure_pi(BASE_URL, "tok", models, provider_id="custom.example")

    providers = json.loads(path.read_text())["providers"]
    assert list(providers) == ["custom.example"]
    assert (
        providers["custom.example"]["baseUrl"] == "http://gateway.test/api/federated/v1"
    )

    settings = json.loads(path.with_name("settings.json").read_text())
    assert settings["defaultProvider"] == "custom.example"
    assert settings["defaultModel"] == "google/gemma-4-31B-it"


def test_configure_pi_default_replacement_policy(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".pi" / "agent" / "models.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"providers": {"other": {"keep": True}}}))
    settings_path = path.with_name("settings.json")
    settings_path.write_text(
        json.dumps(
            {
                "defaultProvider": "other",
                "defaultModel": "keep",
                "theme": "dark",
            }
        )
    )

    assert configure_pi(BASE_URL, "tok", models, provider_id="custom.example") == path
    settings = json.loads(settings_path.read_text())
    assert settings == {
        "defaultProvider": "other",
        "defaultModel": "keep",
        "theme": "dark",
    }
    assert json.loads(path.read_text())["providers"]["other"] == {"keep": True}

    first = (path.read_bytes(), settings_path.read_bytes())
    configure_pi(BASE_URL, "tok", models, provider_id="custom.example")
    assert (path.read_bytes(), settings_path.read_bytes()) == first

    configure_pi(
        BASE_URL,
        "tok",
        models,
        provider_id="custom.example",
        replace_default=True,
    )
    settings = json.loads(settings_path.read_text())
    assert settings["defaultProvider"] == "custom.example"
    assert settings["defaultModel"] == "google/gemma-4-31B-it"
    assert settings["theme"] == "dark"

    del settings["defaultModel"]
    settings_path.write_text(json.dumps(settings))
    configure_pi(BASE_URL, "tok", models, provider_id="custom.example")
    settings = json.loads(settings_path.read_text())
    assert settings["defaultProvider"] == "custom.example"
    assert settings["defaultModel"] == "google/gemma-4-31B-it"
    assert settings["theme"] == "dark"


def _fake_catalog(version: str) -> tuple[dict[str, Any], str]:
    return {"models": [{"slug": "gpt-5.4", "supports_parallel_tool_calls": True}]}, (
        f"prompt for {version}"
    )


def test_configure_codex_rejects_chat_only_selection_before_writing(
    home: Path, models: list[AgentModel]
) -> None:
    chat_only = [m for m in models if m.id == "google/gemma-4-31B-it"]
    path = home / ".codex" / "alcf.config.toml"
    path.parent.mkdir(parents=True)
    path.write_text("model = 'keep-me'\n")

    with pytest.raises(typer.BadParameter, match="Responses API"):
        configure_codex(
            BASE_URL,
            "tok",
            chat_only,
            version="0.149.1",
            fetch_catalog=_fake_catalog,
        )

    assert path.read_text() == "model = 'keep-me'\n"


def test_configure_codex_splits_providers_by_wire_api(
    home: Path, models: list[AgentModel], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ALCF_SESSION_ID", "legacy-must-not-be-used")
    path = configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.90.0",
        fetch_catalog=_fake_catalog,
        profile=None,
    )
    config = tomlkit.parse(path.read_text())
    providers = config["model_providers"]
    assert providers["alcf-inference-service"]["wire_api"] == "responses"
    assert providers["alcf-inference-service-chat"]["wire_api"] == "chat"
    for provider in providers.values():
        assert "env_http_headers" not in provider
    assert config["model"] == "google/gemma-4-31B-it"
    assert config["model_provider"] == "alcf-inference-service-chat"

    catalog = json.loads(
        (home / ".codex" / "catalogs" / "openai-gpt-oss-120b.json").read_text()
    )
    entry = catalog["models"][0]
    assert entry["slug"] == "openai/gpt-oss-120b"
    assert entry["context_window"] == 65536
    assert entry["base_instructions"] == "prompt for 0.90.0"
    assert entry["supports_parallel_tool_calls"] is False
    # vLLM rejects the Lark-grammar custom tool that "freeform" produces.
    assert entry["apply_patch_tool_type"] is None

    profile = tomlkit.parse(
        (home / ".codex" / "alcf-openai-gpt-oss-120b.config.toml").read_text()
    )
    assert profile["model_provider"] == "alcf-inference-service"
    assert (home / ".codex" / "alcf-google-gemma-4-31B-it.config.toml").exists()


def test_configure_codex_default_replacement_uses_original_model_order(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".codex" / "config.toml"
    path.parent.mkdir(parents=True)
    path.write_text(
        'model = "keep"\nmodel_provider = "mine"\nunrelated = "preserved"\n'
    )

    configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.90.0",
        fetch_catalog=_fake_catalog,
        profile=None,
    )
    config = tomlkit.parse(path.read_text())
    assert config["model"] == "keep"
    assert config["model_provider"] == "mine"
    assert config["unrelated"] == "preserved"

    first = path.read_bytes()
    configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.90.0",
        fetch_catalog=_fake_catalog,
        profile=None,
    )
    assert path.read_bytes() == first

    configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.90.0",
        fetch_catalog=_fake_catalog,
        profile=None,
        replace_default=True,
    )
    config = tomlkit.parse(path.read_text())
    assert config["model"] == "google/gemma-4-31B-it"
    assert config["model_provider"] == "alcf-inference-service-chat"
    assert config["unrelated"] == "preserved"


@pytest.mark.parametrize(
    ("default_model", "expected_provider"),
    [
        ("openai/gpt-oss-120b", "custom.example"),
        ("google/gemma-4-31B-it", "custom.example-chat"),
    ],
)
def test_configure_codex_custom_provider_id(
    home: Path,
    models: list[AgentModel],
    default_model: str,
    expected_provider: str,
) -> None:
    path = home / ".codex" / "config.toml"
    path.parent.mkdir(parents=True)
    path.write_text(
        f'model = "{default_model}"\nmodel_provider = "alcf-inference-service"\n'
    )

    configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.90.0",
        fetch_catalog=_fake_catalog,
        profile=None,
        provider_id="custom.example",
    )

    config = tomlkit.parse(path.read_text())
    assert config["model"] == default_model  # user's model choice preserved
    assert config["model_provider"] == expected_provider
    assert config["model_providers"]["custom.example"]["wire_api"] == "responses"
    assert config["model_providers"]["custom.example-chat"]["wire_api"] == "chat"

    profile = tomlkit.parse(
        (home / ".codex" / "alcf-openai-gpt-oss-120b.config.toml").read_text()
    )
    assert profile["model_provider"] == "custom.example"
    assert profile["model_providers"]["custom.example"]


def _model_with_inputs(*modalities: str) -> AgentModel:
    return AgentModel(
        id="m",
        name="M",
        context_window=None,
        endpoints=("responses",),
        capabilities=ModelCapabilities(input_modalities=list(modalities)),
    )


def test_input_modalities_filtered_to_agent_schema() -> None:
    upstream, prompt = _fake_catalog("0.90.0")

    multimodal = _model_with_inputs("text", "image", "audio", "video", "image")
    assert pi_model_entry(multimodal)["input"] == ["text", "image"]
    codex = build_codex_catalog(upstream, prompt, multimodal, "0.90.0")
    assert codex["models"][0]["input_modalities"] == ["text", "image", "audio"]

    video_only = _model_with_inputs("video")
    assert "input" not in pi_model_entry(video_only)
    codex = build_codex_catalog(upstream, prompt, video_only, "0.90.0")
    assert codex["models"][0]["input_modalities"] == ["text"]


@pytest.mark.parametrize(
    ("provider_id", "expected_provider"),
    [(None, "alcf-inference-service"), ("custom.example", "custom.example")],
)
def test_configure_codex_replaces_incompatible_existing_default(
    home: Path,
    models: list[AgentModel],
    provider_id: str | None,
    expected_provider: str,
) -> None:
    path = home / ".codex" / "config.toml"
    path.parent.mkdir()
    path.write_text(
        'model = "google/gemma-4-31B-it"\n'
        'model_provider = "alcf-inference-service-chat"\n'
    )

    configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.100.0",
        fetch_catalog=_fake_catalog,
        profile=None,
        provider_id=provider_id,
    )

    config = tomlkit.parse(path.read_text())
    assert config["model"] == "openai/gpt-oss-120b"
    assert config["model_provider"] == expected_provider
    assert f"{expected_provider}-chat" not in config["model_providers"]
    assert config["model_catalog_json"] == str(
        home / ".codex" / "catalogs" / "openai-gpt-oss-120b.json"
    )


def test_configure_codex_new_versions_drop_chat_only_models(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".codex" / "config.toml"
    path.parent.mkdir()
    path.write_text('model = "my-model"\nmodel_provider = "mine"\n')

    configure_codex(
        BASE_URL,
        "tok",
        models,
        version="0.100.0",
        fetch_catalog=_fake_catalog,
        profile=None,
    )
    config = tomlkit.parse(path.read_text())
    assert config["model"] == "my-model"  # user's choice preserved
    assert "alcf-inference-service-chat" not in config["model_providers"]
    assert not (home / ".codex" / "alcf-google-gemma-4-31B-it.config.toml").exists()


def test_configure_claude(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALCF_SESSION_ID", "legacy-must-not-be-used")
    summaries = [ModelPublic.model_validate(m) for m in CATALOG_MODELS]
    models = select_models(summaries, [], AGENT_ENDPOINTS["claude"])
    path = home / ".claude" / "settings.json"
    path.parent.mkdir()
    path.write_text(json.dumps({"theme": "dark", "env": {"FOO": "1"}}))

    assert (
        configure_claude(BASE_URL, "tok", models, token_helper=HELPER, profile=None)
        == path
    )
    config = json.loads(path.read_text())
    assert config["theme"] == "dark"
    assert config["apiKeyHelper"] == "/opt/bin/alcf-tokens get-token inference"
    assert config["env"] == {
        "FOO": "1",
        "ANTHROPIC_BASE_URL": "http://gateway.test/api/federated",
        "ANTHROPIC_MODEL": "openai/gpt-oss-120b",
        "ANTHROPIC_DEFAULT_OPUS_MODEL": "openai/gpt-oss-120b",
        "ANTHROPIC_DEFAULT_SONNET_MODEL": "openai/gpt-oss-120b",
        "ANTHROPIC_DEFAULT_HAIKU_MODEL": "openai/gpt-oss-120b",
        "CLAUDE_CODE_MAX_CONTEXT_TOKENS": "65536",
    }

    # Without a helper, the token is embedded and the stale helper removed.
    configure_claude(BASE_URL, "tok", models, profile=None)
    config = json.loads(path.read_text())
    assert "apiKeyHelper" not in config
    assert config["env"]["ANTHROPIC_AUTH_TOKEN"] == "tok"


def test_configure_claude_default_replacement_policy(
    home: Path, models: list[AgentModel]
) -> None:
    second = AgentModel(
        id="second/messages",
        name="Second",
        context_window=None,
        endpoints=("messages",),
        capabilities=ModelCapabilities(),
    )
    claude_models = [second, *(m for m in models if m.supports_messages)]
    path = home / ".claude" / "settings.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "theme": "dark",
                "env": {
                    "FOO": "1",
                    "ANTHROPIC_MODEL": "keep",
                    "ANTHROPIC_DEFAULT_OPUS_MODEL": "keep-opus",
                    "ANTHROPIC_DEFAULT_SONNET_MODEL": "keep-sonnet",
                    "ANTHROPIC_DEFAULT_HAIKU_MODEL": "keep-haiku",
                    "CLAUDE_CODE_MAX_CONTEXT_TOKENS": "12345",
                },
            }
        )
    )

    configure_claude(BASE_URL, "tok", claude_models, profile=None)
    config = json.loads(path.read_text())
    assert config["theme"] == "dark"
    assert config["env"]["FOO"] == "1"
    assert config["env"]["ANTHROPIC_MODEL"] == "keep"
    assert config["env"]["ANTHROPIC_DEFAULT_OPUS_MODEL"] == "keep-opus"
    assert config["env"]["ANTHROPIC_DEFAULT_SONNET_MODEL"] == "keep-sonnet"
    assert config["env"]["ANTHROPIC_DEFAULT_HAIKU_MODEL"] == "keep-haiku"
    assert config["env"]["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] == "12345"

    first = path.read_bytes()
    configure_claude(BASE_URL, "tok", claude_models, profile=None)
    assert path.read_bytes() == first

    configure_claude(BASE_URL, "tok", claude_models, profile=None, replace_default=True)
    config = json.loads(path.read_text())
    assert config["theme"] == "dark"
    assert config["env"]["FOO"] == "1"
    for key in (
        "ANTHROPIC_MODEL",
        "ANTHROPIC_DEFAULT_OPUS_MODEL",
        "ANTHROPIC_DEFAULT_SONNET_MODEL",
        "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    ):
        assert config["env"][key] == "second/messages"
    assert "CLAUDE_CODE_MAX_CONTEXT_TOKENS" not in config["env"]


def test_agent_configure_claude_rejects_models_without_messages(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_module, "InferenceClient", lambda *_: sdk_client)
    monkeypatch.setattr(
        "alcf_ai.commands.agent.get_access_token", lambda _service: "tok"
    )

    result = CliRunner().invoke(
        cli, ["agent", "configure", "claude", "-m", "google/gemma-4-31B-it"]
    )
    assert result.exit_code != 0
    assert "No models serving messages" in result.output
    assert not (home / ".claude" / "settings.json").exists()


def _executable(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\n")
    path.chmod(0o755)
    return path


def test_token_helper_skips_uv_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "uv-cache"
    cached = _executable(cache / "archive-v0" / "abc" / "bin" / "alcf-tokens")
    durable = _executable(tmp_path / "bin" / "alcf-ai")
    monkeypatch.setenv("UV_CACHE_DIR", str(cache))
    monkeypatch.setenv("PATH", f"{cached.parent}:{durable.parent}")

    assert token_helper_command() == [str(durable), "auth", "get-access-token"]

    monkeypatch.setenv("PATH", str(cached.parent))
    assert token_helper_command() is None


def test_agent_configure_cli(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_module, "InferenceClient", lambda *_: sdk_client)
    monkeypatch.setattr(
        "alcf_ai.commands.agent.get_access_token", lambda _service: "tok"
    )
    monkeypatch.setattr("alcf_ai.commands.agent.token_helper_command", lambda: HELPER)
    monkeypatch.setenv("COLUMNS", "200")

    result = CliRunner().invoke(
        cli,
        ["agent", "configure", "opencode", "-m", "gpt-oss-120b"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert "openai/gpt-oss-120b" in result.output and "gemma" not in result.output
    assert "Access tokens refresh automatically" in result.output
    assert (
        "opencode -m alcf-inference-service-federated/openai/gpt-oss-120b"
        in result.output
    )
    config = json.loads((home / ".config/opencode/opencode.jsonc").read_text())
    assert list(config["provider"]["alcf-inference-service-federated"]["models"]) == [
        "openai/gpt-oss-120b"
    ]
    assert config["plugin"] == [["alcf-ai-opencode-plugin", {"tokenHelper": HELPER}]]


@pytest.mark.parametrize("agent", ["opencode", "codex", "pi", "claude"])
@pytest.mark.parametrize("explicit", [False, True])
def test_agent_configure_passes_only_explicit_model_replacement(
    home: Path,
    sdk_client: InferenceClient,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
    explicit: bool,
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    monkeypatch.setenv("ALCF_AI_MODEL", "gpt-oss-120b")
    calls: list[dict[str, Any]] = []

    def fake_configurator(*args: Any, **kwargs: Any) -> Path:
        calls.append(kwargs)
        return home / f"{agent}.json"

    monkeypatch.setattr(f"alcf_ai.commands.agent.configure_{agent}", fake_configurator)
    args = ["agent", "configure", agent]
    if explicit:
        args.extend(["-m", "gpt-oss-120b"])

    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert calls[0]["replace_default"] is explicit


@pytest.mark.parametrize("agent", ["opencode", "codex", "pi", "claude"])
def test_agent_configure_unknown_model_is_a_parameter_error(
    home: Path,
    sdk_client: InferenceClient,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)

    result = CliRunner().invoke(
        cli, ["agent", "configure", agent, "--model", "does-not-exist"]
    )

    assert result.exit_code == 2
    assert "Unknown or inaccessible model(s): does-not-exist" in _plain_output(
        result.output
    )


@pytest.mark.parametrize("agent", ["codex", "claude"])
def test_agent_configure_invalid_profile_skips_auth(
    home: Path,
    sdk_client: InferenceClient,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)

    def unexpected_auth(_service: str) -> str:
        raise AssertionError(
            "credentials should not be requested for an invalid profile"
        )

    monkeypatch.setattr("alcf_ai.commands.agent.get_access_token", unexpected_auth)

    result = CliRunner().invoke(
        cli, ["agent", "configure", agent, "--profile", "bad/profile"]
    )

    assert result.exit_code == 2
    assert "profile names must start" in _plain_output(result.output).lower()


@pytest.mark.parametrize("agent", ["opencode", "pi"])
def test_agent_configure_rejects_profile_for_agents_without_profiles(
    home: Path,
    sdk_client: InferenceClient,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    path = home / f"{agent}.json"
    monkeypatch.setitem(CONFIGURATORS, agent, lambda *_, **__: path)
    runner = CliRunner()

    result = runner.invoke(cli, ["agent", "configure", agent, "--profile", "custom"])

    assert result.exit_code == 2
    assert "Profiles are only supported for Claude and Codex" in _plain_output(
        result.output
    )

    result = runner.invoke(cli, ["agent", "configure", agent], catch_exceptions=False)
    assert result.exit_code == 0, result.output


def test_configure_opencode_v2_schema(home: Path, models: list[AgentModel]) -> None:
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "provider": {"alcf-inference-service": {}, "other": {}},
                "plugin": ["alcf-ai-opencode-plugin@0.1.0"],
                "plugins": [{"package": "alcf-ai-opencode-plugin", "options": {}}],
            }
        )
    )
    cached = home / ".cache" / "opencode" / "packages" / "alcf-ai-opencode-plugin@0.1"
    cached.mkdir(parents=True)

    configure_opencode(BASE_URL, "tok", models, token_helper=HELPER, version="2.0.1")
    config = json.loads(path.read_text())
    assert config["model"] == ("alcf-inference-service-federated/google/gemma-4-31B-it")
    assert config["provider"] == {"other": {}}
    assert "plugin" not in config
    assert config["plugins"] == [
        {"package": "alcf-ai-opencode-plugin", "options": {"tokenHelper": HELPER}}
    ]
    provider = config["providers"]["alcf-inference-service-federated"]
    assert provider["package"] == "@opencode/ai/providers/openai-compatible"
    assert provider["settings"]["baseURL"] == "http://gateway.test/api/federated/v1"
    assert provider["settings"]["apiKey"] == "alcf-ai-auto-refresh"
    assert "headers" not in provider
    assert set(provider["models"]) == {"openai/gpt-oss-120b", "google/gemma-4-31B-it"}
    assert not cached.exists()


def test_configure_opencode_v2_custom_provider_id(
    home: Path, models: list[AgentModel]
) -> None:
    path = configure_opencode(
        BASE_URL,
        "tok",
        models,
        token_helper=HELPER,
        version="2.0.1",
        provider_id="custom.example",
    )

    config = json.loads(path.read_text())
    assert config["model"] == "custom.example/google/gemma-4-31B-it"
    assert list(config["providers"]) == ["custom.example"]
    assert config["plugins"] == [
        {
            "package": "alcf-ai-opencode-plugin",
            "options": {
                "tokenHelper": HELPER,
                "providerIdPattern": r"custom\.example",
            },
        }
    ]


def test_opencode_v2_model_entry() -> None:
    model = AgentModel(
        id="m",
        name="M",
        context_window=1000,
        endpoints=("responses",),
        capabilities=ModelCapabilities.model_validate(
            {
                "input_modalities": ["text", "image"],
                "tool_calling": {"supported": True},
                "reasoning": {
                    "supported": True,
                    "effort_levels": ["low", "high"],
                    "default_effort": "high",
                    "separate_output": True,
                },
            }
        ),
    )
    assert opencode_v2_model_entry(model) == {
        "name": "M",
        "capabilities": {
            "tools": True,
            "input": ["text", "image"],
            "reasoning": {"supported": True, "effort": ["low", "high"]},
        },
        "settings": {"reasoningEffort": "high"},
        "compatibility": {"reasoningField": "reasoning"},
        "limit": {"context": 1000},
    }


def test_configure_backs_up_changed_config(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".pi" / "agent" / "models.json"
    path.parent.mkdir(parents=True)
    path.write_text('{"providers": {}}')

    configure_pi(BASE_URL, "tok", models)
    backups = list(path.parent.glob("models.json.bak.*"))
    assert [b.read_text() for b in backups] == ['{"providers": {}}']

    # An unchanged rewrite leaves no further backup.
    configure_pi(BASE_URL, "tok", models)
    assert list(path.parent.glob("models.json.bak.*")) == backups


def test_configure_writes_through_symlinks(
    home: Path, models: list[AgentModel]
) -> None:
    real = home / "dotfiles" / "models.json"
    real.parent.mkdir()
    real.write_text("{}")
    link = home / ".pi" / "agent" / "models.json"
    link.parent.mkdir(parents=True)
    link.symlink_to(real)

    configure_pi(BASE_URL, "tok", models)
    assert link.is_symlink()
    assert "alcf-inference-service" in json.loads(real.read_text())["providers"]


@pytest.mark.parametrize("content", ["{not json", "[1, 2]"])
def test_agent_configure_refuses_unparseable_config(
    home: Path,
    sdk_client: InferenceClient,
    monkeypatch: pytest.MonkeyPatch,
    content: str,
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    path = home / ".pi" / "agent" / "models.json"
    path.parent.mkdir(parents=True)
    path.write_text(content)

    result = CliRunner().invoke(cli, ["agent", "configure", "pi"])
    assert result.exit_code == 1
    assert "Refusing to modify" in result.output
    assert path.read_text() == content


def test_configure_codex_refuses_unparseable_config(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".codex" / "config.toml"
    path.parent.mkdir()
    path.write_text("model = [")
    with pytest.raises(ConfigLoadError):
        configure_codex(
            BASE_URL,
            "tok",
            models,
            version="0.120.0",
            fetch_catalog=_fake_catalog,
            profile=None,
        )
    assert path.read_text() == "model = ["


def test_configure_codex_refuses_unparseable_generated_profile(
    home: Path, models: list[AgentModel]
) -> None:
    model = next(m for m in models if m.supports_responses)
    path = home / ".codex" / "alcf-openai-gpt-oss-120b.config.toml"
    path.parent.mkdir(parents=True)
    path.write_text("model = [")

    with pytest.raises(ConfigLoadError) as exc_info:
        configure_codex(
            BASE_URL,
            "tok",
            [model],
            version="0.120.0",
            fetch_catalog=_fake_catalog,
            profile=None,
        )

    assert exc_info.value.path == path
    assert path.read_text() == "model = ["


def _plain_output(output: str) -> str:
    """Normalize ANSI styling and Rich panel wrapping for CLI diagnostics."""
    return " ".join(click.unstyle(output).replace("│", " ").split())


def _prepare_agent_cli(
    sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli_module, "InferenceClient", lambda *_: sdk_client)
    monkeypatch.setattr(
        "alcf_ai.commands.agent.get_access_token", lambda _service: "tok"
    )
    monkeypatch.setattr("alcf_ai.commands.agent.token_helper_command", lambda: HELPER)


def _capture_exec(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def fake_execvpe(file: str, args: list[str], env: dict[str, str]) -> None:
        calls.append({"file": file, "args": args, "env": env})

    monkeypatch.setattr("alcf_ai.commands.agent.os.execvpe", fake_execvpe)
    return calls


def test_configure_codex_default_profile_and_version_floor(
    home: Path, models: list[AgentModel]
) -> None:
    path = configure_codex(
        BASE_URL, "tok", models, version="0.134.0", fetch_catalog=_fake_catalog
    )

    assert path == home / ".codex" / "alcf.config.toml"
    assert not (home / ".codex" / "config.toml").exists()
    config = tomlkit.parse(path.read_text())
    assert config["model"] == "openai/gpt-oss-120b"
    assert config["model_provider"] == "alcf-inference-service"
    assert config["model_catalog_json"].endswith("openai-gpt-oss-120b.json")

    model_profile = tomlkit.parse(
        (home / ".codex" / "alcf-openai-gpt-oss-120b.config.toml").read_text()
    )
    provider = model_profile["model_providers"]["alcf-inference-service"]
    assert provider["base_url"] == "http://gateway.test/api/federated/v1"

    with pytest.raises(typer.BadParameter, match="external profiles"):
        configure_codex(
            BASE_URL,
            "tok",
            models,
            version="0.133.0",
            fetch_catalog=_fake_catalog,
        )


def test_agent_configure_claude_profile_defaults_and_opt_out(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    runner = CliRunner()

    result = runner.invoke(
        cli,
        ["agent", "configure", "claude", "-m", "gpt-oss-120b"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert (home / ".claude" / "profiles" / "alcf.json").is_file()
    assert not (home / ".claude" / "settings.json").exists()
    assert "claude --settings " in result.output

    result = runner.invoke(
        cli,
        ["agent", "configure", "claude", "--no-profile", "-m", "gpt-oss-120b"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert (home / ".claude" / "settings.json").is_file()

    result = runner.invoke(
        cli,
        ["agent", "configure", "claude", "--profile", "other", "--no-profile"],
    )
    assert result.exit_code == 2
    assert "--no-profile cannot be combined with --profile" in _plain_output(
        result.output
    )


def test_agent_configure_prompts_before_overwrite_and_yes_bypasses(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    original = json.dumps({"theme": "dark"})
    path.write_text(original)
    runner = CliRunner()

    result = runner.invoke(
        cli, ["agent", "configure", "opencode", "-m", "gpt-oss-120b"]
    )
    assert result.exit_code == 1
    assert "Overwrite" in result.output
    assert path.read_text() == original
    assert not list(path.parent.glob("opencode.jsonc.bak.*"))

    result = runner.invoke(
        cli,
        ["agent", "configure", "opencode", "-m", "gpt-oss-120b", "--yes"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert path.read_text() != original
    backups = list(path.parent.glob("opencode.jsonc.bak.*"))
    assert len(backups) == 1
    assert backups[0].read_text() == original


def test_agent_run_opencode_uses_isolated_federated_config(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)

    result = CliRunner().invoke(
        cli,
        ["agent", "run", "opencode", "-m", "gpt-oss-120b", "--", "--help"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert calls[0]["file"] == "opencode"
    assert calls[0]["args"] == ["opencode", "--help"]
    config = json.loads(calls[0]["env"]["OPENCODE_CONFIG_CONTENT"])
    assert config["model"] == ("alcf-inference-service-federated/openai/gpt-oss-120b")
    provider = config["provider"]["alcf-inference-service-federated"]
    assert provider["options"]["baseURL"] == "http://gateway.test/api/federated/v1"
    assert "headers" not in provider["options"]
    assert "ALCF_SESSION_ID" not in calls[0]["env"]
    assert not (home / ".config" / "opencode" / "opencode.jsonc").exists()


def test_agent_run_opencode_custom_provider_id(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)

    result = CliRunner().invoke(
        cli,
        [
            "agent",
            "run",
            "opencode",
            "-m",
            "gpt-oss-120b",
            "--provider-id",
            "custom.example",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    config = json.loads(calls[0]["env"]["OPENCODE_CONFIG_CONTENT"])
    assert config["model"] == "custom.example/openai/gpt-oss-120b"
    assert list(config["provider"]) == ["custom.example"]
    assert config["plugin"][0][1]["providerIdPattern"] == r"custom\.example"


def test_agent_run_codex_one_shot_and_responses_requirement(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    monkeypatch.setattr("alcf_ai.commands.agent.codex_version", lambda: "0.134.0")
    calls = _capture_exec(monkeypatch)
    runner = CliRunner()

    result = runner.invoke(
        cli,
        ["agent", "run", "codex", "-m", "gpt-oss-120b", "--", "--help"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert calls[0]["file"] == "codex"
    assert calls[0]["args"][1:3] == ["--model", "openai/gpt-oss-120b"]
    assert calls[0]["args"][-1] == "--help"
    joined_args = "\n".join(calls[0]["args"])
    assert 'model_provider="alcf-inference-service"' in joined_args
    assert (
        "model_providers.alcf-inference-service.base_url="
        '"http://gateway.test/api/federated/v1"'
    ) in joined_args
    assert calls[0]["env"]["ALCF_API_KEY"] == "tok"
    assert "env_http_headers" not in joined_args
    assert "ALCF_SESSION_ID" not in calls[0]["env"]
    assert not (home / ".codex").exists()
    # Codex gets real model metadata, from our cache rather than its config.
    catalog = home / ".cache/alcf-ai/codex-0.134.0/openai~gpt-oss-120b.json"
    assert f'model_catalog_json="{catalog}"' in joined_args
    assert json.loads(catalog.read_text())["models"][0]["context_window"] == 65536

    result = runner.invoke(
        cli, ["agent", "run", "codex", "-m", "google/gemma-4-31B-it"]
    )
    assert result.exit_code == 2
    assert "does not support the Responses API" in _plain_output(result.output)
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("existing_auth", "version", "preserve_command"),
    [
        ("command", "0.134.0", True),
        ("command", "0.117.9", False),
        ("bearer", "0.134.0", False),
    ],
)
def test_codex_launch_uses_safe_authentication(
    home: Path,
    models: list[AgentModel],
    existing_auth: str,
    version: str,
    preserve_command: bool,
) -> None:
    provider = "alcf-inference-service"
    config_path = home / ".codex" / "config.toml"
    config_path.parent.mkdir()
    if existing_auth == "command":
        config_path.write_text(
            f"[model_providers.{provider}.auth]\n"
            'command = "alcf-tokens"\nargs = ["get-token", "inference"]\n'
        )
    else:
        config_path.write_text(
            f'[model_providers.{provider}]\nexperimental_bearer_token = "stale-token"\n'
        )
    original = config_path.read_text()
    model = next(m for m in models if m.id == "openai/gpt-oss-120b")

    env, args = codex_launch(BASE_URL, "new-token", model, version=version)

    joined_args = "\n".join(args)
    env_key = f'model_providers.{provider}.env_key="ALCF_API_KEY"'
    assert (env_key not in joined_args) is preserve_command
    assert "experimental_bearer_token" not in joined_args
    assert "new-token" not in joined_args
    assert env["ALCF_API_KEY"] == "new-token"
    assert config_path.read_text() == original


def test_agent_run_codex_custom_provider_id(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    monkeypatch.setattr("alcf_ai.commands.agent.codex_version", lambda: "0.134.0")
    calls = _capture_exec(monkeypatch)

    result = CliRunner().invoke(
        cli,
        [
            "agent",
            "run",
            "codex",
            "-m",
            "gpt-oss-120b",
            "--provider-id",
            "custom.😀",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    joined_args = "\n".join(calls[0]["args"])
    assert 'model_provider="custom.😀"' in joined_args
    assert (
        'model_providers."custom.😀".base_url="http://gateway.test/api/federated/v1"'
        in joined_args
    )


def test_agent_run_codex_profile_checks_version_and_forwards_no_model(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)
    profile = home / ".codex" / "alcf.config.toml"
    profile.parent.mkdir()
    profile.write_text("")
    runner = CliRunner()

    monkeypatch.setattr("alcf_ai.commands.agent.codex_version", lambda: "0.133.0")
    result = runner.invoke(cli, ["agent", "run", "codex", "--profile", "alcf"])
    assert result.exit_code == 2
    assert "does not support external profiles" in _plain_output(result.output)
    assert not calls

    monkeypatch.setattr("alcf_ai.commands.agent.codex_version", lambda: "0.134.0")
    result = runner.invoke(
        cli, ["agent", "run", "codex", "--profile", "alcf"], catch_exceptions=False
    )
    assert result.exit_code == 0, result.output
    assert calls[0]["args"] == ["codex", "--profile", "alcf"]


def test_provider_id_cli_validation(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)
    runner = CliRunner()

    cases = [
        (
            ["agent", "configure", "claude", "--provider-id", "custom"],
            "only supported for OpenCode, Codex, and pi",
        ),
        (
            ["agent", "run", "claude", "--provider-id", "custom"],
            "only supported for OpenCode and Codex",
        ),
        (
            ["agent", "run", "aider", "--provider-id", "custom"],
            "only supported for OpenCode and Codex",
        ),
        (
            ["agent", "run", "codex", "--profile", "alcf", "--provider-id", "custom"],
            "--profile cannot be combined with --provider-id",
        ),
    ]
    for args, message in cases:
        result = runner.invoke(cli, args)
        assert result.exit_code == 2, (args, result.output)
        assert message in _plain_output(result.output)

    for provider_id in ("", "bad id", "bad/id"):
        result = runner.invoke(
            cli, ["agent", "run", "opencode", "--provider-id", provider_id]
        )
        assert result.exit_code == 2, (provider_id, result.output)
        assert "Provider ID must not" in _plain_output(result.output)
    assert not calls


def test_agent_run_claude_profile_and_model_conflict(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)
    profile = home / ".claude" / "profiles" / "research.json"
    profile.parent.mkdir(parents=True)
    profile.write_text("{}")
    runner = CliRunner()

    result = runner.invoke(
        cli,
        ["agent", "run", "claude", "--profile", "research", "--", "--verbose"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert calls[0]["args"] == [
        "claude",
        "--settings",
        str(profile),
        "--verbose",
    ]
    assert "ANTHROPIC_CUSTOM_HEADERS" not in calls[0]["env"]
    assert "ALCF_SESSION_ID" not in calls[0]["env"]

    result = runner.invoke(
        cli,
        [
            "agent",
            "run",
            "claude",
            "--profile",
            "research",
            "-m",
            "gpt-oss-120b",
        ],
    )
    assert result.exit_code == 2
    assert "--profile cannot be combined with --default-model" in _plain_output(
        result.output
    )
    assert len(calls) == 1


def test_agent_run_aider_uses_federated_environment(
    sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)

    result = CliRunner().invoke(
        cli,
        ["agent", "run", "aider", "-m", "gpt-oss-120b", "--", "--yes-always"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert calls[0]["args"] == ["aider", "--yes-always"]
    assert calls[0]["env"]["OPENAI_API_BASE"] == "http://gateway.test/api/federated/v1"
    assert calls[0]["env"]["OPENAI_API_KEY"] == "tok"
    assert calls[0]["env"]["AIDER_MODEL"] == "openai/openai/gpt-oss-120b"
    assert "ALCF_SESSION_ID" not in calls[0]["env"]


def _add_default_model(
    gateway: FakeGateway, extra_models: list[dict[str, Any]] | None = None
) -> None:
    gateway.routes["GET /api/catalog/v1/models"] = httpx.Response(
        200,
        json=[
            *CATALOG_MODELS,
            catalog_model(
                "nemochonk-flash",
                ["chat/completions", "responses", "messages"],
                uid=4,
            ),
            *(extra_models or []),
        ],
    )


def test_agent_default_model_precedence(
    home: Path,
    sdk_client: InferenceClient,
    gateway: FakeGateway,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _add_default_model(gateway)
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)
    runner = CliRunner()

    result = runner.invoke(cli, ["agent", "run", "aider"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert calls[-1]["env"]["AIDER_MODEL"] == "openai/nemochonk-flash"

    monkeypatch.setenv("ALCF_AI_MODEL", "gpt-oss-120b")
    result = runner.invoke(cli, ["agent", "run", "aider"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert calls[-1]["env"]["AIDER_MODEL"] == "openai/openai/gpt-oss-120b"

    result = runner.invoke(
        cli,
        ["agent", "run", "aider", "-m", "google/gemma-4-31B-it"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert calls[-1]["env"]["AIDER_MODEL"] == "openai/google/gemma-4-31B-it"


def test_agent_configure_prioritizes_default_without_dropping_models(
    home: Path,
    sdk_client: InferenceClient,
    gateway: FakeGateway,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _add_default_model(gateway, [catalog_model("alpha/messages", ["messages"], uid=5)])
    _prepare_agent_cli(sdk_client, monkeypatch)

    result = CliRunner().invoke(
        cli, ["agent", "configure", "pi"], catch_exceptions=False
    )
    assert result.exit_code == 0, result.output
    config = json.loads((home / ".pi" / "agent" / "models.json").read_text())
    configured = config["providers"]["alcf-inference-service"]["models"]
    assert [m["id"] for m in configured] == [
        "nemochonk-flash",
        "google/gemma-4-31B-it",
        "openai/gpt-oss-120b",
    ]
    assert "--model nemochonk-flash" in result.output


# --- Upgrading a configuration written by alcf-ai 0.x --------------------------------

LEGACY_BASE = "https://inference-api.alcf.anl.gov/resource_server"
LEGACY_TARA = "alcf-inference-service-tara-api"
LEGACY_METIS = "alcf-inference-service-metis-api"
# A provider the user wrote by hand, with an ID and name of their own.
HANDWRITTEN = f"{LEGACY_BASE}/minerva/api/v1"


def _opencode_provider(cluster: str, model: str) -> dict[str, Any]:
    return {
        "name": f"ALCF Inference Service ({cluster}, Direct API)",
        "options": {"baseURL": f"{LEGACY_BASE}/{cluster}/api/v1"},
        "models": {model: {}},
    }


def test_opencode_upgrade_replaces_legacy_providers_and_model_refs(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    mine = {"name": "Mine", "options": {"baseURL": HANDWRITTEN}}
    path.write_text(
        json.dumps(
            {
                "theme": "dark",
                "model": f"{LEGACY_TARA}/openai/gpt-oss-120b",
                "agent": {"plan": {"model": f"{LEGACY_METIS}/gpt-oss-120b"}},
                "provider": {
                    LEGACY_TARA: _opencode_provider("tara", "openai/gpt-oss-120b"),
                    LEGACY_METIS: _opencode_provider("metis", "gpt-oss-120b"),
                    "mine": mine,
                },
            }
        )
    )
    configure_opencode(BASE_URL, "tok", models)
    config = json.loads(path.read_text())
    federated = "alcf-inference-service-federated"
    assert set(config["provider"]) == {"mine", federated}
    assert config["provider"]["mine"] == mine and config["theme"] == "dark"
    assert config["model"] == f"{federated}/openai/gpt-oss-120b"
    # The per-cluster upstream name is an alias of the federated model.
    assert config["agent"]["plan"]["model"] == f"{federated}/openai/gpt-oss-120b"


@pytest.mark.parametrize("version", ["1.18.0", "2.0.1"])
def test_opencode_upgrade_keeps_a_provider_whose_model_is_not_configured(
    home: Path,
    models: list[AgentModel],
    caplog: pytest.LogCaptureFixture,
    version: str,
) -> None:
    path = home / ".config" / "opencode" / "opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "model": f"{LEGACY_TARA}/gone",
                "provider": {
                    LEGACY_TARA: _opencode_provider("tara", "gone"),
                    LEGACY_METIS: _opencode_provider("metis", "gpt-oss-120b"),
                },
            }
        )
    )
    configure_opencode(BASE_URL, "tok", models, version=version)
    config = json.loads(path.read_text())
    assert config["model"] == f"{LEGACY_TARA}/gone"
    assert LEGACY_TARA in config["provider"] and LEGACY_METIS not in config["provider"]
    if version == "2.0.1":
        assert set(config["providers"]) == {"alcf-inference-service-federated"}
    assert f"Kept {LEGACY_TARA}" in caplog.text


def test_pi_upgrade_replaces_legacy_providers_and_defaults(
    home: Path, models: list[AgentModel]
) -> None:
    path = home / ".pi" / "agent" / "models.json"
    path.parent.mkdir(parents=True)
    mine = {"baseUrl": HANDWRITTEN, "models": []}
    legacy = {"baseUrl": f"{LEGACY_BASE}/metis/api/v1", "models": []}
    path.write_text(json.dumps({"providers": {"mine": mine, LEGACY_METIS: legacy}}))
    settings = path.with_name("settings.json")
    settings.write_text(
        json.dumps(
            {
                "theme": "dark",
                "defaultProvider": LEGACY_METIS,
                "defaultModel": "gpt-oss-120b",
                "enabledModels": [
                    f"{LEGACY_METIS}/gpt-oss-120b",
                    f"{LEGACY_METIS}/*",
                    "mine/x",
                ],
            }
        )
    )
    configure_pi(BASE_URL, "tok", models)
    providers = json.loads(path.read_text())["providers"]
    assert set(providers) == {"mine", "alcf-inference-service"}
    assert providers["mine"] == mine
    assert json.loads(settings.read_text()) == {
        "theme": "dark",
        "defaultProvider": "alcf-inference-service",
        "defaultModel": "openai/gpt-oss-120b",
        "enabledModels": [
            "alcf-inference-service/openai/gpt-oss-120b",
            "alcf-inference-service/*",
            "mine/x",
        ],
    }


def test_pi_upgrade_declining_settings_does_not_partially_write_models(
    home: Path, models: list[AgentModel], monkeypatch: pytest.MonkeyPatch
) -> None:
    path = home / ".pi" / "agent" / "models.json"
    path.parent.mkdir(parents=True)
    legacy = {"baseUrl": f"{LEGACY_BASE}/metis/api/v1", "models": []}
    path.write_text(json.dumps({"providers": {LEGACY_METIS: legacy}}))
    settings = path.with_name("settings.json")
    settings.write_text(
        json.dumps({"defaultProvider": LEGACY_METIS, "defaultModel": "gpt-oss-120b"})
    )
    original_models = path.read_text()
    original_settings = settings.read_text()
    prompts: list[str] = []

    def confirm(message: str, **_: Any) -> bool:
        prompts.append(message)
        if str(settings) in message:
            raise typer.Abort
        return True

    monkeypatch.setattr("alcf_ai.agent.typer.confirm", confirm)
    approval = _AUTO_APPROVE_OVERWRITES.set(False)
    try:
        with pytest.raises(typer.Abort):
            configure_pi(BASE_URL, "tok", models)
    finally:
        _AUTO_APPROVE_OVERWRITES.reset(approval)

    assert len(prompts) == 2
    assert path.read_text() == original_models
    assert settings.read_text() == original_settings
    assert list(path.parent.glob("*.bak.*")) == []

    configure_pi(BASE_URL, "tok", models)
    assert set(json.loads(path.read_text())["providers"]) == {"alcf-inference-service"}
    assert json.loads(settings.read_text()) == {
        "defaultProvider": "alcf-inference-service",
        "defaultModel": "openai/gpt-oss-120b",
    }


@pytest.mark.parametrize("old_model", ["gpt-oss-120b", "gone"])
def test_codex_upgrade_moves_the_default_to_the_federated_provider(
    home: Path, models: list[AgentModel], old_model: str
) -> None:
    path = home / ".codex" / "alcf.config.toml"
    path.parent.mkdir(parents=True)
    path.write_text(
        f"""
model = "{old_model}"
model_provider = "{LEGACY_METIS}"

[model_providers.{LEGACY_METIS}]
name = "ALCF Inference Service (Metis, Direct API)"
base_url = "{LEGACY_BASE}/metis/api/v1"

[model_providers.mine]
name = "Mine"
base_url = "{HANDWRITTEN}"
"""
    )
    configure_codex(
        BASE_URL, "tok", models, version="0.134.0", fetch_catalog=_fake_catalog
    )
    config = tomlkit.parse(path.read_text()).unwrap()
    assert config["model_provider"] == "alcf-inference-service"
    assert config["model"] == "openai/gpt-oss-120b"
    assert set(config["model_providers"]) == {"mine", "alcf-inference-service"}


def test_codex_upgrade_migrates_inline_profile_provider_references(
    home: Path, models: list[AgentModel], caplog: pytest.LogCaptureFixture
) -> None:
    path = home / ".codex" / "alcf.config.toml"
    path.parent.mkdir(parents=True)
    path.write_text(
        f"""
model = "gpt-oss-120b"
model_provider = "{LEGACY_METIS}"

[model_providers.{LEGACY_METIS}]
name = "ALCF Inference Service (Metis, Direct API)"
base_url = "{LEGACY_BASE}/metis/api/v1"

[model_providers.{LEGACY_TARA}]
name = "ALCF Inference Service (Tara, Direct API)"
base_url = "{LEGACY_BASE}/tara/api/v1"

[profiles.configured]
model = "gpt-oss-120b"
model_provider = "{LEGACY_METIS}"

[profiles.unconfigured]
model = "gone"
model_provider = "{LEGACY_TARA}"
"""
    )

    configure_codex(
        BASE_URL, "tok", models, version="0.134.0", fetch_catalog=_fake_catalog
    )

    config = tomlkit.parse(path.read_text()).unwrap()
    assert config["model"] == "openai/gpt-oss-120b"
    assert config["model_provider"] == "alcf-inference-service"
    assert config["profiles"]["configured"] == {
        "model": "openai/gpt-oss-120b",
        "model_provider": "alcf-inference-service",
    }
    assert config["profiles"]["unconfigured"] == {
        "model": "gone",
        "model_provider": LEGACY_TARA,
    }
    assert set(config["model_providers"]) == {
        LEGACY_TARA,
        "alcf-inference-service",
    }
    assert f"Kept {LEGACY_TARA}" in caplog.text
    assert f"{LEGACY_TARA}/gone" in caplog.text


def test_toml_differing_only_in_blank_lines_is_left_alone(tmp_path: Path) -> None:
    path = tmp_path / "alcf-m.config.toml"
    path.write_text('model = "m"\n\n\n[auth]\ncommand = "c"\n')
    # Unapproved: a rewrite would prompt.
    _write_toml(path, tomlkit.parse('model = "m"\n\n[auth]\ncommand = "c"\n'))
    assert "\n\n\n" in path.read_text()
    assert list(tmp_path.iterdir()) == [path]


def test_codex_explicit_model_becomes_the_profile_default(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    monkeypatch.setattr("alcf_ai.agent.codex_version", lambda: "0.134.0")
    path = home / ".codex" / "alcf.config.toml"
    path.parent.mkdir(parents=True)
    path.write_text('model = "old"\nmodel_provider = "alcf-inference-service"\n')
    stale = path.with_name("alcf-tara-ergo.config.toml")
    stale.write_text(f'base_url = "{LEGACY_BASE}/tara/api/v1"\n')

    catalog = home / ".codex" / "catalogs" / "openai-gpt-oss-120b.json"
    catalog.parent.mkdir()
    catalog.write_text("{}")  # generated for an older Codex

    # One prompt for the profile; generated catalogs are replaced silently.
    result = CliRunner().invoke(
        cli,
        ["agent", "configure", "codex", "-m", "gpt-oss-120b"],
        input="y\n",
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert list(catalog.parent.iterdir()) == [catalog]
    assert json.loads(catalog.read_text())["models"]

    # Running it again changes nothing: no prompts (no input given), no backups.
    before = sorted(p.name for p in (home / ".codex").iterdir())
    for _ in range(2):
        result = CliRunner().invoke(
            cli, ["agent", "configure", "codex", "-m", "gpt-oss-120b"], input=""
        )
        assert result.exit_code == 0, result.output
    assert sorted(p.name for p in (home / ".codex").iterdir()) == before
    assert tomlkit.parse(path.read_text())["model"] == "openai/gpt-oss-120b"
    assert "1 per-cluster Codex profile(s)" in result.output and stale.exists()


# --- Pinning a deployment ------------------------------------------------------------

PINNED = "http://gateway.test/api/deployments/sophia~openai~gpt-oss-120b/v1"


@pytest.mark.parametrize("agent", ["claude", "opencode", "codex", "aider"])
def test_agent_run_can_pin_a_deployment(
    home: Path,
    sdk_client: InferenceClient,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    monkeypatch.setattr("alcf_ai.commands.agent.codex_version", lambda: "0.134.0")
    calls = _capture_exec(monkeypatch)
    result = CliRunner().invoke(
        cli,
        ["agent", "run", agent, "-d", "sophia/openai/gpt-oss-120b"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    env, args = calls[0]["env"], calls[0]["args"]
    match agent:
        case "claude":
            assert env["ANTHROPIC_BASE_URL"] == PINNED.removesuffix("/v1")
            assert env["ANTHROPIC_MODEL"] == "openai/gpt-oss-120b"
        case "opencode":
            assert PINNED in env["OPENCODE_CONFIG_CONTENT"]
        case "codex":
            assert f'base_url="{PINNED}"' in "\n".join(args)
        case "aider":
            assert env["OPENAI_API_BASE"] == PINNED


def test_agent_run_explains_the_removed_cluster_option(
    home: Path, sdk_client: InferenceClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _prepare_agent_cli(sdk_client, monkeypatch)
    calls = _capture_exec(monkeypatch)
    result = CliRunner().invoke(
        cli, ["agent", "run", "claude", "--default-cluster", "tara"]
    )
    assert result.exit_code == 2 and "--deployment" in _plain_output(result.output)
    assert not calls
