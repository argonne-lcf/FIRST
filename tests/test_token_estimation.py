"""Unit tests for preflight token estimation across all LLM API payloads.

These are pure-unit tests over ``first_common`` schema only -- no DB required.
"""

import dataclasses

import pytest

from first_common.schema.endpoints.base import BasePayload
from first_common.schema.endpoints.llm import (
    AnthropicMessagesPayload,
    OpenAIChatCompletionsPayload,
    OpenAIEmbeddingsPayload,
    OpenAIResponsesPayload,
)
from first_common.schema.endpoints.systemone import SystemOnePayload
from first_common.schema.endpoints.token_estimation import (
    CHARS_PER_TOKEN,
    DEFAULT_OUTPUT_ESTIMATE,
    IMAGE_TOKEN_ESTIMATE,
    MAX_OUTPUT_ESTIMATE,
    TokenEstimate,
    count_input,
    count_tool_chars,
    estimate_input_tokens,
    estimate_tool_tokens,
    estimate_total_tokens,
)

# A base64-ish blob that must NOT be counted toward the char total.
BLOB = "A" * 100_000


# --------------------------------------------------------------------------
# Low-level helpers
# --------------------------------------------------------------------------


def test_estimate_input_tokens_counts_string_chars() -> None:
    text = "x" * (CHARS_PER_TOKEN * 10)
    assert estimate_input_tokens([{"role": "user", "content": text}]) == 10


def test_estimate_input_tokens_floor_is_one() -> None:
    # Empty / whitespace-only content still costs at least one token.
    assert estimate_input_tokens([]) == 1
    assert estimate_input_tokens([{"role": "user", "content": ""}]) == 1


def test_estimate_input_tokens_multiple_nodes_accumulate() -> None:
    a = [{"role": "user", "content": "y" * (CHARS_PER_TOKEN * 3)}]
    b = "z" * (CHARS_PER_TOKEN * 2)
    assert estimate_input_tokens(a, b) == 5


def test_estimate_input_tokens_none_node_contributes_nothing() -> None:
    msgs = [{"role": "user", "content": "w" * (CHARS_PER_TOKEN * 4)}]
    assert estimate_input_tokens(msgs, None) == 4


@pytest.mark.parametrize("part_type", ["image", "image_url", "input_image"])
def test_image_parts_add_fixed_estimate_and_ignore_blob(part_type: str) -> None:
    """Image parts cost a flat estimate; their base64 payload is not counted."""
    msgs = [
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "hi"},
                {
                    "type": part_type,
                    "image_url": {"url": f"data:image/png;base64,{BLOB}"},
                },
            ],
        }
    ]
    # "hi" (2 chars -> 0 tokens) + one image, floored to at least 1.
    assert estimate_input_tokens(msgs) == IMAGE_TOKEN_ESTIMATE


def test_anthropic_image_source_data_excluded() -> None:
    msgs = [
        {
            "role": "user",
            "content": [{"type": "image", "source": {"data": BLOB}}],
        }
    ]
    assert estimate_input_tokens(msgs) == IMAGE_TOKEN_ESTIMATE


def test_tool_call_arguments_counted() -> None:
    args = "q" * (CHARS_PER_TOKEN * 5)
    msgs = [
        {
            "role": "assistant",
            "tool_calls": [
                {"type": "function", "function": {"name": "f", "arguments": args}}
            ],
        }
    ]
    # name "f" (1 char) + args (20 chars) = 21 chars -> 5 tokens.
    assert estimate_input_tokens(msgs) == (1 + CHARS_PER_TOKEN * 5) // CHARS_PER_TOKEN


def test_scan_tolerates_unknown_shapes() -> None:
    # Numbers, bools, and unknown dict keys contribute nothing (no raise).
    assert estimate_input_tokens([1, 2.5, True, {"unknown": "ignored"}]) == 1


# --------------------------------------------------------------------------
# estimate_tool_tokens
# --------------------------------------------------------------------------


def test_estimate_tool_tokens_none_and_empty_are_zero() -> None:
    assert estimate_tool_tokens(None) == 0
    assert estimate_tool_tokens([]) == 0


def test_estimate_tool_tokens_measures_repr() -> None:
    tools = [{"type": "function"}]
    assert estimate_tool_tokens(tools) == len(str(tools)) // CHARS_PER_TOKEN


# --------------------------------------------------------------------------
# estimate_total_tokens (output estimate + context clamping)
# --------------------------------------------------------------------------


def test_total_uses_default_output_when_uncapped() -> None:
    assert estimate_total_tokens(100, max_context=None, max_output=None) == (
        100 + DEFAULT_OUTPUT_ESTIMATE
    )


def test_total_uses_client_cap_when_given() -> None:
    assert estimate_total_tokens(100, max_context=None, max_output=50) == 150


def test_total_clamps_output_to_remaining_context() -> None:
    # Only 30 tokens of context remain, so a 500-token output is clamped to 30.
    assert estimate_total_tokens(70, max_context=100, max_output=500) == 100


def test_total_output_never_negative_when_input_exceeds_context() -> None:
    # Input already over context -> output clamped to 0, total == input.
    assert estimate_total_tokens(200, max_context=100, max_output=500) == 200


def test_total_default_output_also_clamped() -> None:
    assert estimate_total_tokens(10, max_context=20, max_output=None) == 20


# --------------------------------------------------------------------------
# Payload.estimate_tokens: one path per LLM API
# --------------------------------------------------------------------------


def test_base_payload_defaults_to_zero() -> None:
    class Dummy(BasePayload):
        endpoint = "dummy"

    assert Dummy(model="m").estimate_tokens(1000).total_estimated_tokens == 0
    assert Dummy(model="m").estimate_tokens(None).total_estimated_tokens == 0


def test_openai_chat_completions_input_plus_default_output() -> None:
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "h" * (CHARS_PER_TOKEN * 8)}],
    )
    assert (
        payload.estimate_tokens(None).total_estimated_tokens
        == 8 + DEFAULT_OUTPUT_ESTIMATE
    )


def test_openai_chat_completions_prefers_max_completion_tokens() -> None:
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "hi"}],
        max_completion_tokens=42,
        max_tokens=999,
    )
    # input "hi" -> 0 chars//4 floored to 1; output prefers max_completion_tokens.
    assert payload.estimate_tokens(None).total_estimated_tokens == 1 + 42


def test_openai_chat_completions_falls_back_to_legacy_max_tokens() -> None:
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "hi"}],
        max_tokens=7,
    )
    assert payload.estimate_tokens(None).total_estimated_tokens == 1 + 7


def test_openai_chat_completions_includes_tools() -> None:
    tools = [{"type": "function", "function": {"name": "search"}}]
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "hi"}],
        max_tokens=10,
        tools=tools,
    )
    expected_input = 1 + estimate_tool_tokens(tools)
    assert payload.estimate_tokens(None).total_estimated_tokens == expected_input + 10


def test_openai_responses_counts_input_and_instructions() -> None:
    payload = OpenAIResponsesPayload(
        model="m",
        input="a" * (CHARS_PER_TOKEN * 4),
        instructions="b" * (CHARS_PER_TOKEN * 2),
        max_output_tokens=5,
    )
    assert payload.estimate_tokens(None).total_estimated_tokens == (4 + 2) + 5


def test_openai_responses_default_output() -> None:
    payload = OpenAIResponsesPayload(model="m", input="hello")
    assert (
        payload.estimate_tokens(None).total_estimated_tokens
        == 1 + DEFAULT_OUTPUT_ESTIMATE
    )


def test_anthropic_messages_uses_required_max_tokens() -> None:
    payload = AnthropicMessagesPayload(
        model="m",
        messages=[{"role": "user", "content": "c" * (CHARS_PER_TOKEN * 6)}],
        system="s" * (CHARS_PER_TOKEN * 2),
        max_tokens=100,
    )
    assert payload.estimate_tokens(None).total_estimated_tokens == (6 + 2) + 100


def test_anthropic_messages_max_tokens_is_required() -> None:
    with pytest.raises(ValueError):
        AnthropicMessagesPayload(  # type: ignore[call-arg]
            model="m", messages=[{"role": "user", "content": "hi"}]
        )


def test_anthropic_messages_clamped_by_context() -> None:
    payload = AnthropicMessagesPayload(
        model="m",
        messages=[{"role": "user", "content": "x" * (CHARS_PER_TOKEN * 10)}],
        max_tokens=1000,
    )
    # input=10, context=50 -> output clamped to 40, total 50.
    assert payload.estimate_tokens(50).total_estimated_tokens == 50


# --------------------------------------------------------------------------
# Embeddings: distinct input shapes
# --------------------------------------------------------------------------


def test_embeddings_single_string() -> None:
    payload = OpenAIEmbeddingsPayload(model="m", input="e" * (CHARS_PER_TOKEN * 9))
    assert payload.estimate_tokens(None).total_estimated_tokens == 9


def test_embeddings_list_of_strings() -> None:
    payload = OpenAIEmbeddingsPayload(
        model="m",
        input=["a" * CHARS_PER_TOKEN * 3, "b" * CHARS_PER_TOKEN * 2],
    )
    # (12 + 8) chars // 4 = 5 tokens.
    assert payload.estimate_tokens(None).total_estimated_tokens == 5


def test_embeddings_pretokenized_ids_counted_directly() -> None:
    payload = OpenAIEmbeddingsPayload(model="m", input=[1, 2, 3, 4, 5])
    assert payload.estimate_tokens(None).total_estimated_tokens == 5


def test_embeddings_batch_of_token_arrays() -> None:
    payload = OpenAIEmbeddingsPayload(model="m", input=[[1, 2, 3], [4, 5]])
    assert payload.estimate_tokens(None).total_estimated_tokens == 5


def test_embeddings_empty_input_floored_to_one() -> None:
    payload = OpenAIEmbeddingsPayload(model="m", input=[])
    assert payload.estimate_tokens(None).total_estimated_tokens == 1


def test_embeddings_clamped_by_context() -> None:
    payload = OpenAIEmbeddingsPayload(model="m", input=[1, 2, 3, 4, 5])
    assert payload.estimate_tokens(3).total_estimated_tokens == 3


def test_embeddings_never_adds_output_estimate() -> None:
    # Embeddings produce no completion tokens; estimate must equal the input.
    payload = OpenAIEmbeddingsPayload(model="m", input="z" * (CHARS_PER_TOKEN * 7))
    assert payload.estimate_tokens(None).total_estimated_tokens == 7


def test_embeddings_ignore_learned_params() -> None:
    # The learned params are accepted for interface uniformity but do nothing.
    payload = OpenAIEmbeddingsPayload(model="m", input="z" * (CHARS_PER_TOKEN * 7))
    assert (
        payload.estimate_tokens(
            None, chars_per_token=2.0, output_estimate=999
        ).total_estimated_tokens
        == 7
    )


# --------------------------------------------------------------------------
# Learned chars-per-token ratio (input side)
# --------------------------------------------------------------------------


def test_learned_chars_per_token_scales_input_estimate() -> None:
    # 40 chars at the default ratio (4) = 10 tokens; at a learned 2.0 = 20.
    msgs = [{"role": "user", "content": "x" * 40}]
    assert estimate_input_tokens(msgs) == 10
    assert estimate_input_tokens(msgs, chars_per_token=2.0) == 20


def test_learned_chars_per_token_zero_falls_back_to_default() -> None:
    # A falsy ratio must not divide-by-zero; it falls back to CHARS_PER_TOKEN.
    msgs = [{"role": "user", "content": "x" * 40}]
    assert estimate_input_tokens(msgs, chars_per_token=0.0) == 10


def test_learned_chars_per_token_applies_to_tools() -> None:
    tools = [{"type": "function", "function": {"name": "search"}}]
    chars = count_tool_chars(tools)
    assert estimate_tool_tokens(tools, chars_per_token=2.0) == int(chars / 2.0)


def test_learned_chars_per_token_leaves_image_estimate_flat() -> None:
    # A steeper ratio scales text but the flat per-image cost is untouched.
    msgs = [
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "x" * 40},
                {
                    "type": "image_url",
                    "image_url": {"url": "data:image/png;base64,AAA"},
                },
            ],
        }
    ]
    # 40 chars / 2.0 = 20 text tokens + one flat image estimate.
    assert estimate_input_tokens(msgs, chars_per_token=2.0) == 20 + IMAGE_TOKEN_ESTIMATE


def test_chat_completions_uses_learned_chars_per_token() -> None:
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "x" * 40}],
        max_tokens=5,
    )
    # 40 chars / 2.0 = 20 input tokens + 5 output.
    assert (
        payload.estimate_tokens(None, chars_per_token=2.0).total_estimated_tokens == 25
    )


# --------------------------------------------------------------------------
# Learned output estimate (output side)
# --------------------------------------------------------------------------


def test_output_estimate_replaces_default_when_uncapped() -> None:
    assert (
        estimate_total_tokens(
            100, max_context=None, max_output=None, output_estimate=300
        )
        == 400
    )


def test_output_estimate_never_exceeds_client_cap() -> None:
    # Learned 5000 but client capped at 500 -> reserve only up to the cap.
    assert (
        estimate_total_tokens(
            100, max_context=None, max_output=500, output_estimate=5000
        )
        == 600
    )


def test_output_estimate_below_cap_shrinks_reservation() -> None:
    # Learned 200 under a client cap of 5000 -> reserve the smaller learned value.
    assert (
        estimate_total_tokens(
            100, max_context=None, max_output=5000, output_estimate=200
        )
        == 300
    )


def test_output_estimate_clamped_by_context() -> None:
    assert (
        estimate_total_tokens(70, max_context=100, max_output=None, output_estimate=500)
        == 100
    )


def test_output_estimate_clamped_by_global_max() -> None:
    assert (
        estimate_total_tokens(
            100, max_context=None, max_output=None, output_estimate=10**9
        )
        == 100 + MAX_OUTPUT_ESTIMATE
    )


def test_chat_completions_uses_learned_output_estimate() -> None:
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "hi"}],
        max_tokens=5000,
    )
    # input "hi" -> 1 token; learned output 42 < cap 5000.
    assert (
        payload.estimate_tokens(None, output_estimate=42).total_estimated_tokens
        == 1 + 42
    )


def test_anthropic_learned_output_below_required_max_tokens() -> None:
    payload = AnthropicMessagesPayload(
        model="m",
        messages=[{"role": "user", "content": "c" * (CHARS_PER_TOKEN * 6)}],
        max_tokens=1000,
    )
    # Learned 30 output shrinks the reservation below the required max_tokens.
    assert (
        payload.estimate_tokens(None, output_estimate=30).total_estimated_tokens
        == 6 + 30
    )


# --------------------------------------------------------------------------
# TokenEstimate: the input basis carried to settlement and the InferenceLog
# --------------------------------------------------------------------------


def test_base_payload_estimate_is_zero() -> None:
    class Dummy(BasePayload):
        endpoint = "dummy"

    assert Dummy(model="m").estimate_tokens(1000) == TokenEstimate()


def test_estimate_input_chars_match_count_input_for_chat() -> None:
    msgs = [{"role": "user", "content": "x" * 40}]
    tools = [{"type": "function", "function": {"name": "s"}}]
    payload = OpenAIChatCompletionsPayload(model="m", messages=msgs, tools=tools)
    est = payload.estimate_tokens(None)
    assert est.input_chars == count_input(msgs)[0] + count_tool_chars(tools)
    assert est.input_images == 0


def test_estimate_counts_images() -> None:
    msgs = [
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "hello"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA"}},
            ],
        }
    ]
    est = OpenAIChatCompletionsPayload(model="m", messages=msgs).estimate_tokens(None)
    assert est.input_chars == len("hello")
    assert est.input_images == 1


def test_anthropic_estimate_basis_includes_system_and_tools() -> None:
    payload = AnthropicMessagesPayload(
        model="m",
        messages=[{"role": "user", "content": "c" * 12}],
        system="s" * 8,
        max_tokens=10,
        tools=[{"type": "function", "function": {"name": "f"}}],
    )
    est = payload.estimate_tokens(None)
    assert est.input_chars == 12 + 8 + count_tool_chars(payload.tools)
    assert est.input_images == 0


def test_estimate_records_learned_calibration() -> None:
    payload = OpenAIChatCompletionsPayload(
        model="m",
        messages=[{"role": "user", "content": "x" * 40}],
        max_tokens=5000,
    )
    assert payload.estimate_tokens(None) == TokenEstimate(
        total_estimated_tokens=10 + 5000, input_chars=40
    )
    # The learned float output estimate is rounded for the reservation but
    # recorded as given.
    est = payload.estimate_tokens(None, chars_per_token=2.0, output_estimate=41.6)
    assert est == TokenEstimate(
        total_estimated_tokens=20 + 42,
        est_chars_per_token=2.0,
        est_output_tokens=41.6,
        input_chars=40,
    )


def test_estimate_is_frozen() -> None:
    est = TokenEstimate(total_estimated_tokens=1)
    with pytest.raises(dataclasses.FrozenInstanceError):
        est.total_estimated_tokens = 2  # type: ignore[misc]


def test_embeddings_estimate_basis() -> None:
    est = OpenAIEmbeddingsPayload(model="m", input=["ab", "cde"]).estimate_tokens(
        None, chars_per_token=2.0, output_estimate=10
    )
    assert est.input_chars == 5
    assert est.est_chars_per_token is None
    assert est.est_output_tokens is None
    assert OpenAIEmbeddingsPayload(model="m", input=[1, 2]).estimate_tokens(
        None
    ) == TokenEstimate(total_estimated_tokens=2)


# --------------------------------------------------------------------------
# SystemOne: one shared prefill, no generated output
# --------------------------------------------------------------------------


def _systemone(**overrides: object) -> SystemOnePayload:
    values: dict[str, object] = {
        "model": "example/decision-model",
        "state": {"ticket": "Checkout is unavailable"},
        "questions": {"urgent": {"type": "noul", "instructions": "Is this urgent?"}},
    }
    return SystemOnePayload.model_validate(values | overrides)


def test_systemone_payload_is_opaque_and_unary_only() -> None:
    images = ["data:image/png;base64,AAAA"]
    payload = _systemone(
        state=[{"arbitrary": [1, True, None]}],
        questions={"free-form": {"future_question_type": {"anything": "goes"}}},
        images=images,
        media_kwargs={"detail": "high"},
        stream=False,
    )
    dumped = payload.model_dump(exclude_unset=True, exclude={"endpoint"})
    assert dumped["state"] == [{"arbitrary": [1, True, None]}]
    assert dumped["questions"] == payload.questions
    assert dumped["images"] == images
    assert dumped["media_kwargs"] == {"detail": "high"}
    assert "stream" not in dumped

    with pytest.raises(ValueError):
        _systemone(stream=True)
    with pytest.raises(ValueError):
        _systemone(questions={})
    with pytest.raises(ValueError):
        _systemone(questions=[])


def test_systemone_estimates_state_once_and_all_questions_once() -> None:
    one = _systemone()
    state_chars = len('{"ticket":"Checkout is unavailable"}')
    one_question_chars = len(
        '{"urgent":{"type":"noul","instructions":"Is this urgent?"}}'
    )
    assert one.estimate_tokens(None) == TokenEstimate(
        total_estimated_tokens=(state_chars + one_question_chars) // CHARS_PER_TOKEN,
        input_chars=state_chars + one_question_chars,
    )

    two = _systemone(
        questions={
            "urgent": {"type": "noul", "instructions": "Is this urgent?"},
            "team": {
                "type": "choice",
                "criteria": {"billing": None, "technical": None},
            },
        }
    )
    two_question_chars = one_question_chars + len(
        ',"team":{"type":"choice","criteria":{"billing":null,"technical":null}}'
    )
    assert two.estimate_tokens(None).input_chars == state_chars + two_question_chars


def test_systemone_uses_learned_input_ratio_but_no_output_allowance() -> None:
    payload = _systemone()
    baseline = payload.estimate_tokens(None)
    learned = payload.estimate_tokens(None, chars_per_token=2.0, output_estimate=9999)
    assert learned == TokenEstimate(
        total_estimated_tokens=baseline.input_chars // 2,
        est_chars_per_token=2.0,
        input_chars=baseline.input_chars,
    )


def test_systemone_ignores_base64_media_extensions_for_estimation() -> None:
    text_only = _systemone().estimate_tokens(None)
    with_media = _systemone(
        images=[f"data:image/png;base64,{BLOB}"],
        videos=[[{"base64": BLOB}]],
        media_kwargs={"blob": BLOB},
    )
    assert with_media.estimate_tokens(None) == text_only
    assert with_media.model_dump()["images"] == [f"data:image/png;base64,{BLOB}"]


def test_systemone_estimate_clamps_to_context() -> None:
    payload = _systemone()
    assert payload.estimate_tokens(3).total_estimated_tokens == 3
