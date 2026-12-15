"""Generic payload for endpoints without a dedicated FIRST integration."""

from typing import ClassVar, Literal

from pydantic import Field

from first_common.schema.endpoints.base import BasePayload


class GenericEndpointPayload(BasePayload, dynamic_endpoint=True):
    """Pass backend-specific fields to a direct ``/v1/{endpoint}`` path.

    The URL, not the request body, supplies ``endpoint``. Each request returns
    one JSON response, uses zero-token accounting by default, and is not
    restarted after a read timeout because the backend may still be working.
    """

    endpoint: str = Field(..., min_length=1)  # type: ignore[misc]
    retry_read_timeout: ClassVar[bool] = False
    stream: Literal[False] | None = Field(default=None, exclude=True)
