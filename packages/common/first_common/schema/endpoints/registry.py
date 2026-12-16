"""Typed payload schemas for inference endpoints that FIRST validates."""

from collections.abc import Mapping

from .base import BasePayload
from .llm import (
    AnthropicMessagesPayload,
    OpenAIChatCompletionsPayload,
    OpenAIEmbeddingsPayload,
    OpenAIResponsesPayload,
)

# Endpoints not listed here are passed through as GenericEndpointPayload.
PAYLOAD_SCHEMAS: Mapping[str, type[BasePayload]] = {
    "chat/completions": OpenAIChatCompletionsPayload,
    "responses": OpenAIResponsesPayload,
    "messages": AnthropicMessagesPayload,
    "embeddings": OpenAIEmbeddingsPayload,
}
