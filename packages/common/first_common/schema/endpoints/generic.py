"""Generic payload for endpoints without a dedicated FIRST integration."""

from typing import ClassVar, Literal

from pydantic import Field

from first_common.schema.endpoints.base import BasePayload


class GenericEndpointPayload(BasePayload):
    """Pass backend-specific fields to a direct ``/v1/{endpoint}`` path.

    Each request returns one JSON response, uses zero-token accounting by
    default, and is not restarted after a read timeout because the backend may
    still be working.
    """

    retry_read_timeout: ClassVar[bool] = False
    stream: Literal[False] | None = Field(default=None, exclude=True)
