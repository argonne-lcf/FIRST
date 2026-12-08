import os
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import click
import pytest
from typer.testing import CliRunner

import alcf_ai.agent as agent_module
from alcf_ai.cli import cli


def _plain_output(output: str) -> str:
    """Normalize ANSI styling and Rich panel wrapping for CLI diagnostics."""
    return " ".join(click.unstyle(output).replace("│", " ").split())


@pytest.fixture(autouse=True)
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("ALCF_AI_MODEL", raising=False)
    return tmp_path


def test_agent_run_claude_profile_allows_default_model_and_cluster(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = home / ".claude" / "profiles" / "alcf.json"
    profile.parent.mkdir(parents=True)
    profile.write_text("{}")
    calls: list[list[str]] = []

    def fake_execvpe(file: str, args: list[str], env: dict[str, str]) -> None:
        calls.append(args)

    monkeypatch.setattr(os, "execvpe", fake_execvpe)

    result = CliRunner().invoke(
        cli,
        ["agent", "run", "claude", "--profile", "alcf", "--", "--verbose"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    assert calls == [["claude", "--settings", str(profile), "--verbose"]]


def test_agent_run_claude_profile_rejects_explicit_model(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = home / ".claude" / "profiles" / "alcf.json"
    profile.parent.mkdir(parents=True)
    profile.write_text("{}")
    calls: list[list[str]] = []

    def fake_execvpe(file: str, args: list[str], env: dict[str, str]) -> None:
        calls.append(args)

    monkeypatch.setattr(os, "execvpe", fake_execvpe)

    result = CliRunner().invoke(
        cli,
        [
            "agent",
            "run",
            "claude",
            "--profile",
            "alcf",
            "--default-model",
            "mistral-large-4",
        ],
    )

    assert result.exit_code == 2
    output = _plain_output(result.output)
    assert "cannot be combined" in output
    assert "--default-model" in output
    assert not calls


def test_agent_configure_claude_no_profile_allows_default_profile_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cli_module = sys.modules["alcf_ai.cli"]
    client = SimpleNamespace(
        base_url="http://gateway.test/",
        list_endpoints=lambda: {"clusters": ["tara"]},
        list_models=lambda cluster: [{"id": "mistral-large-4"}],
    )
    profiles: list[str | None] = []

    def fake_edit_claude(*args: Any) -> None:
        profiles.append(args[4])

    monkeypatch.setattr(cli_module, "_get_client", lambda: client)
    monkeypatch.setattr(agent_module, "get_access_token", lambda service: "tok")
    monkeypatch.setattr(agent_module, "edit_claude", fake_edit_claude)

    result = CliRunner().invoke(
        cli,
        ["agent", "configure", "claude", "--no-profile"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    assert profiles == [None]


@pytest.mark.parametrize("agent", ["opencode", "pi"])
def test_agent_configure_rejects_profile_for_agents_without_profiles(
    agent: str, monkeypatch: pytest.MonkeyPatch, home: Path
) -> None:
    cli_module = sys.modules["alcf_ai.cli"]
    client = SimpleNamespace(
        base_url="http://gateway.test/",
        list_endpoints=lambda: {"clusters": ["tara"]},
        list_models=lambda cluster: [{"id": "mistral-large-4"}],
    )
    monkeypatch.setattr(cli_module, "_get_client", lambda: client)
    monkeypatch.setattr(agent_module, "get_access_token", lambda service: "tok")
    monkeypatch.setattr(agent_module, f"edit_{agent}", lambda *args: None)
    runner = CliRunner()

    result = runner.invoke(cli, ["agent", "configure", agent, "--profile", "custom"])

    assert result.exit_code == 2
    assert "Profiles are only supported" in result.output

    result = runner.invoke(cli, ["agent", "configure", agent], catch_exceptions=False)
    assert result.exit_code == 0, result.output
