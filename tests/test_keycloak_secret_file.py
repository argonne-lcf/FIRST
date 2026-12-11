"""
Keycloak impersonation secrets can be read from a mounted file
(`file:///run/secrets/keycloak/<name>`) so they stay out of the environment.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from first_gateway.settings import KeycloakSettings, read_secret_file

SECRET = "s3cr3t-value"


def _settings(secret: str) -> KeycloakSettings:
    return KeycloakSettings(
        base_url="https://kc.invalid",
        realm="r",
        impersonation_client_id="client",
        impersonation_client_secret=secret,  # type: ignore[arg-type]
        audience="aud",
    )


def test_reads_secret_from_file(tmp_path: Path) -> None:
    path = tmp_path / "tara-pbs"
    path.write_text(SECRET + "\n")
    settings = _settings(f"file://{path}")
    assert settings.impersonation_client_secret.get_secret_value() == SECRET


def test_plain_secret_still_works() -> None:
    settings = _settings(SECRET)
    assert settings.impersonation_client_secret.get_secret_value() == SECRET


def test_secret_from_clients_json(tmp_path: Path) -> None:
    """The FIRST_KEYCLOAK_CLIENTS shape: the JSON holds only the path."""
    path = tmp_path / "tara-pbs"
    path.write_text(SECRET)
    cfg = json.loads(
        json.dumps(
            {
                "base_url": "https://kc.invalid",
                "realm": "r",
                "impersonation_client_id": "client",
                "impersonation_client_secret": f"file://{path}",
                "audience": "aud",
            }
        )
    )
    settings = KeycloakSettings.model_validate(cfg)
    assert settings.impersonation_client_secret.get_secret_value() == SECRET


@pytest.mark.parametrize(
    ("make_value", "message"),
    [
        (lambda _: "file://relative/path", "must be absolute"),
        (lambda p: f"file://{p / 'missing'}", "cannot read secret file"),
        (lambda p: f"file://{p / 'empty'}", "is empty"),
    ],
)
def test_bad_secret_file_is_an_error(
    tmp_path: Path, make_value: Any, message: str
) -> None:
    (tmp_path / "empty").write_text("\n")
    with pytest.raises(ValidationError, match=message):
        _settings(make_value(tmp_path))


def test_errors_never_show_the_secret(tmp_path: Path) -> None:
    path = tmp_path / "tara-pbs"
    path.write_text(SECRET)
    settings = _settings(f"file://{path}")
    assert SECRET not in repr(settings)
    assert SECRET not in str(settings.model_dump())


def test_non_file_values_pass_through() -> None:
    assert read_secret_file(SECRET) == SECRET
    assert read_secret_file(None) is None
