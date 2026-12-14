"""Unary SystemOne payloads and admission estimation."""

import json
from typing import Any, ClassVar, Literal

from pydantic import Field, JsonValue

from .base import BasePayload
from .token_estimation import CHARS_PER_TOKEN, TokenEstimate


def _json_chars(value: Any) -> int:
    """Characters rendered into a SystemOne shared text/JSON prompt."""
    if isinstance(value, str):
        return len(value)
    return len(
        json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    )


class SystemOnePayload(BasePayload):
    """One SystemOne decision over shared state and all of its questions.

    Question values are deliberately opaque: the backend owns their ``choice``,
    ``score`` and ``noul`` semantics. Extra request fields such as ``images``,
    ``videos`` and ``media_kwargs`` pass through without FIRST duplicating the
    media schema. SystemOne is unary only.
    """

    endpoint: ClassVar[Literal["systemone"]] = "systemone"  # pyright: ignore[reportIncompatibleVariableOverride]

    state: JsonValue = Field(...)
    questions: dict[str, JsonValue] = Field(..., min_length=1)
    stream: Literal[False] | None = Field(default=None, exclude=True)

    def estimate_tokens(
        self,
        max_context: int | None,
        *,
        chars_per_token: float | None = None,
        output_estimate: float | None = None,  # noqa: ARG002
    ) -> TokenEstimate:
        """Estimate one shared SystemOne prefill, with zero generated output.

        State is counted once and the questions map once, not once per
        question. Only those two fields are inspected: opaque extension fields
        can carry large base64 media payloads that are not text tokens.
        Backends with per-question prefill semantics need a different
        accounting policy and must not reuse this shared-prefill estimate.
        """
        input_chars = _json_chars(self.state) + _json_chars(self.questions)
        cpt = chars_per_token or CHARS_PER_TOKEN
        input_tokens = max(1, int(input_chars / cpt))
        return TokenEstimate(
            total_estimated_tokens=(
                min(max_context, input_tokens) if max_context else input_tokens
            ),
            est_chars_per_token=chars_per_token,
            input_chars=input_chars,
        )
