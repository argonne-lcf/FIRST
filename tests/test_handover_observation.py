"""Isolated, authenticated handover observation parsing and identity guards."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from first_common.schema.types import MTLSClientConfig
from first_gateway.controllers.routes import catalog
from first_gateway.services.static_handover import HandoverError

DOCUMENT = """# HELP minerva_node_nginx_active_inference_requests bounded requests
minerva_node_collector_fresh{collector="nginx_status"} 1
minerva_node_nginx_active_inference_requests 2
minerva_node_nginx_active_inference_streams 1
minerva_node_nginx_active_tracker_generation 19
minerva_node_nginx_active_tracker_up 1
"""


def test_metric_parser_uses_exact_native_names_and_bounded_integer_values() -> None:
    assert catalog._read_metric(DOCUMENT, "minerva_node_nginx_active_inference_requests") == 2
    assert catalog._read_metric(DOCUMENT, "minerva_node_nginx_active_inference_streams") == 1
    assert catalog._read_metric(DOCUMENT, "minerva_node_collector_fresh", '{collector="nginx_status"}') == 1
    for name, labels in (
        ("nginx_active_inference_requests", ""),
        ("minerva_node_nginx_active_inference_requests_extra", ""),
        ("minerva_node_collector_fresh", '{collector="other"}'),
        ("minerva_node_nginx_active_inference_requests", '{evil="yes"}'),
    ):
        with pytest.raises(HandoverError):
            catalog._read_metric(DOCUMENT, name, labels)
    with pytest.raises(HandoverError, match="integer|missing"):
        catalog._read_metric(DOCUMENT.replace(" 2\n", " 2.5\n"), "minerva_node_nginx_active_inference_requests")


@pytest.mark.parametrize(
    "metrics_url",
    [
        "http://minerva-login-01.example:9443/nodes/minerva-login-01/system/metrics",
        "https://minerva-login-02.example:9443/nodes/minerva-login-01/system/metrics",
        "https://minerva-login-01.example:9444/nodes/minerva-login-01/system/metrics",
        "https://minerva-login-01.example:9443/nodes/minerva-login-02/system/metrics",
        "https://minerva-login-01.example:9443/nodes/minerva-login-01/system/metrics?host=other",
        "https://user@minerva-login-01.example:9443/nodes/minerva-login-01/system/metrics",
    ],
)
async def test_observation_cannot_be_retargeted_to_another_identity(metrics_url: str) -> None:
    deployment = SimpleNamespace(
        api_url="https://minerva-login-01.example:9443/models/model-a",
        mtls=MTLSClientConfig(
            ca_file="/test/ca", cert_file="/test/client", key_file="/test/key"
        ),
    )
    with patch.object(catalog, "_static_checked", new=AsyncMock(return_value=deployment)):
        with pytest.raises(HandoverError, match="pinned|identity"):
            await catalog.static_gateway_activity(
                "minerva/model-a", 7, metrics_url, MagicMock()
            )


async def test_missing_mtls_never_becomes_an_unauthenticated_observation() -> None:
    deployment = SimpleNamespace(
        api_url="https://minerva-login-01.example:9443/models/model-a", mtls=None
    )
    with patch.object(catalog, "_static_checked", new=AsyncMock(return_value=deployment)):
        with pytest.raises(HandoverError, match="pinned"):
            await catalog.static_gateway_activity(
                "minerva/model-a",
                7,
                "https://minerva-login-01.example:9443/nodes/minerva-login-01/system/metrics",
                MagicMock(),
            )
