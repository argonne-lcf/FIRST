from typing import Any

from pydantic import Field

from .base import BasePayload
from .token_estimation import (
    CHARS_PER_TOKEN,
    TokenEstimate,
    estimate_llm_tokens,
)


# https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create
class OpenAIChatCompletionsPayload(BasePayload):
    messages: list[Any]
    stream: bool | None = Field(default=False)
    max_completion_tokens: int | None = Field(default=None, ge=1)
    max_tokens: int | None = Field(default=None, ge=1)  # Legacy but common
    tools: Any = Field(default=None)

    def estimate_tokens(
        self,
        max_context: int | None,
        *,
        chars_per_token: float | None = None,
        output_estimate: float | None = None,
    ) -> TokenEstimate:
        return estimate_llm_tokens(
            self.messages,
            tools=self.tools,
            max_context=max_context,
            max_output=self.max_completion_tokens or self.max_tokens,
            chars_per_token=chars_per_token,
            output_estimate=output_estimate,
        )


# https://platform.openai.com/docs/api-reference/completions/create
class OpenAICompletionsPayload(BasePayload):
    prompt: str | list[str] | list[int] | list[list[int]]
    stream: bool | None = Field(default=False)
    # OpenAI and vLLM default to 16 when unset; left None here so the estimate
    # falls back to the learned / default output estimate instead.
    max_tokens: int | None = Field(default=None, ge=1)

    def estimate_tokens(
        self,
        max_context: int | None,
        *,
        chars_per_token: float | None = None,
        output_estimate: float | None = None,
    ) -> TokenEstimate:
        # Text prompts are scanned like message content; token-id prompts are
        # counted directly (their repr says nothing about their length).
        text: str | list[str] | None = None
        token_ids = 0
        prompt = self.prompt
        if isinstance(prompt, str):
            text = prompt
        elif prompt and isinstance(prompt[0], int):
            token_ids = len(prompt)
        elif prompt and isinstance(prompt[0], list):
            token_ids = sum(len(ids) for ids in prompt)
        else:
            text = prompt  # type: ignore[assignment]
        return estimate_llm_tokens(
            text,
            tools=None,
            max_context=max_context,
            max_output=self.max_tokens,
            chars_per_token=chars_per_token,
            output_estimate=output_estimate,
            pretokenized_tokens=token_ids,
        )


# https://platform.openai.com/docs/api-reference/responses/create
class OpenAIResponsesPayload(BasePayload):
    input: Any
    stream: bool | None = Field(default=False)
    max_output_tokens: int | None = Field(default=None, ge=1)
    tools: Any = Field(default=None)
    instructions: Any = Field(default=None)

    def estimate_tokens(
        self,
        max_context: int | None,
        *,
        chars_per_token: float | None = None,
        output_estimate: float | None = None,
    ) -> TokenEstimate:
        return estimate_llm_tokens(
            self.input,
            self.instructions,
            tools=self.tools,
            max_context=max_context,
            max_output=self.max_output_tokens,
            chars_per_token=chars_per_token,
            output_estimate=output_estimate,
        )


# https://docs.claude.com/en/api/messages
class AnthropicMessagesPayload(BasePayload):
    messages: list[Any]
    system: str | list[Any] | None = Field(default=None)
    stream: bool | None = Field(default=False)
    # Required by the Anthropic API, so the output estimate is bounded by the
    # client's own cap (and remaining context); a learned estimate only lowers
    # it -- the DEFAULT_OUTPUT_ESTIMATE fallback never applies here.
    max_tokens: int = Field(ge=1)
    tools: Any = Field(default=None)  # untyped pass-through, estimator-only

    def estimate_tokens(
        self,
        max_context: int | None,
        *,
        chars_per_token: float | None = None,
        output_estimate: float | None = None,
    ) -> TokenEstimate:
        return estimate_llm_tokens(
            self.messages,
            self.system,
            tools=self.tools,
            max_context=max_context,
            max_output=self.max_tokens,
            chars_per_token=chars_per_token,
            output_estimate=output_estimate,
        )


# https://platform.openai.com/docs/api-reference/embeddings/create
class OpenAIEmbeddingsPayload(BasePayload):
    input: str | list[str] | list[int] | list[list[int]]

    def estimate_tokens(
        self,
        max_context: int | None,
        *,
        chars_per_token: float | None = None,  # noqa: ARG002 (N/A for embeddings)
        output_estimate: float | None = None,  # noqa: ARG002 (N/A for embeddings)
    ) -> TokenEstimate:
        # Embeddings produce no completion tokens and their inputs are often
        # pre-tokenized, so neither learned parameter applies here.
        inp = self.input
        chars = 0
        if isinstance(inp, str):
            chars = len(inp)
            tokens = chars // CHARS_PER_TOKEN
        elif inp and isinstance(inp[0], int):
            # Already tokenized: count tokens directly, don't measure the repr.
            tokens = len(inp)
        elif inp and isinstance(inp[0], list):
            # Batch of token arrays.
            tokens = sum(len(arr) for arr in inp)
        else:
            # Batch of strings (or empty input).
            chars = sum(len(s) for s in inp)  # type: ignore
            tokens = chars // CHARS_PER_TOKEN
        tokens = max(1, tokens)
        return TokenEstimate(
            total_estimated_tokens=min(max_context, tokens) if max_context else tokens,
            input_chars=chars,
        )
