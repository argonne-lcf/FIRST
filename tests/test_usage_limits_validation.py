"""
Plan/apply rejects a token bucket too shallow for the model's context window,
but only while the bucket is on: tpm == 0 turns it off.
"""

from pathlib import Path
from typing import Any

import pytest

from first_common.errors import InvalidSpecError
from first_common.schema.resources import ResourceManifest
from first_gateway.admin.cli import load_resources_from_yaml
from first_gateway.services.plan_apply import validate_resources

RESOURCES_DIR = Path(__file__).parent / "resource_specs"
MAX_MODEL_LEN = 524_288


def _baseline(
    default: dict[str, Any], overrides: list[dict[str, Any]] | None = None
) -> list[ResourceManifest]:
    raw = [
        r.model_dump(mode="json")
        for r in load_resources_from_yaml(RESOURCES_DIR / "baseline")
    ]
    model = next(r for r in raw if r["kind"] == "Model")
    model["spec"]["max_model_len"] = MAX_MODEL_LEN
    model["spec"]["usage_limits"] = {
        "default": default,
        "overrides": overrides or [],
    }
    return [ResourceManifest.model_validate(r) for r in raw]


@pytest.mark.parametrize("burst_tokens", [0, 200_000])
def test_disabled_bucket_skips_burst_check(burst_tokens: int) -> None:
    validate_resources(_baseline({"tpm": 0, "burst_tokens": burst_tokens}))


def test_enabled_bucket_below_context_is_rejected() -> None:
    with pytest.raises(InvalidSpecError, match="burst_tokens"):
        validate_resources(_baseline({"tpm": 100_000, "burst_tokens": 200_000}))


def test_enabled_bucket_at_context_is_accepted() -> None:
    validate_resources(_baseline({"tpm": 100_000, "burst_tokens": MAX_MODEL_LEN}))


def test_override_turning_bucket_on_inherits_default_burst() -> None:
    with pytest.raises(InvalidSpecError, match="override user_id=u1"):
        validate_resources(
            _baseline(
                {"tpm": 0, "burst_tokens": 0},
                [{"kind": "user_id", "id": "u1", "tpm": 100_000}],
            )
        )


def test_override_turning_bucket_off_skips_check() -> None:
    validate_resources(
        _baseline(
            {"tpm": 100_000, "burst_tokens": MAX_MODEL_LEN},
            [{"kind": "user_id", "id": "u1", "tpm": 0, "burst_tokens": 0}],
        )
    )
