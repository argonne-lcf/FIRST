#!/usr/bin/env python3
"""Synthesize Codex-like OpenAI Responses requests matching an ISL/OSL histogram.

Writes one line per request for `responses_blast.py --requests`:

    {"isl": <target input tokens>, "osl": <target output tokens>, "body": {...}}

Each body looks like a coding-agent turn: one `instructions` string shared by
every request (the common system prompt; `responses_blast.py` puts each
agent's nonce in front of it), then a conversation of a task, assistant
"I'll look at X" turns and tool outputs full of synthetic source files, and a
final ask for a long answer.  `max_output_tokens` is the sampled OSL.  The
model decides when to stop, so the real output length is what the harness
reports, not necessarily the target.

Lengths are drawn from the histograms below (from production, Dec 2026;
counts per bucket, bucket = (previous edge, edge]) by stratified sampling, so
even ~100 requests follow the shape; log-uniform inside a bucket.  Input and
output are drawn independently, then paired so input + output fits in
`--max-context`.

    uv run --with tiktoken python tests/load/synth_responses.py -n 100 \\
        --out loadtest-runs/synth-responses.jsonl

With tiktoken (o200k_base, the gpt-oss tokenizer) the input text is cut to the
exact token count; without it a calibrated chars-per-token estimate is used.
Chat-template tokens added by the server are not counted (a few per message).
"""

from __future__ import annotations

import argparse
import bisect
import json
import math
import random
import statistics
from pathlib import Path
from typing import Any

# (upper edge, count) per bucket; the first bucket starts at the given floor.
ISL_FLOOR = 500
ISL_HIST = [
    (500, 0),
    (1_000, 1),
    (2_000, 0),
    (5_000, 52),
    (10_000, 45),
    (20_000, 115),
    (50_000, 180),
    (100_000, 72),
    (200_000, 2),
    (500_000, 0),
    (1_000_000, 2),
]
OSL_FLOOR = 50
OSL_HIST = [
    (500, 20),
    (1_000, 21),
    (2_000, 14),
    (5_000, 34),
    (10_000, 20),
    (20_000, 27),
    (50_000, 331),
]

CHARS_PER_TOKEN = 3.4  # o200k_base on the text below; used without tiktoken

_WORDS = (
    "the of and to in is that for it as was with be by on not this are or from "
    "at which but have an had they you were their one all we can her has there "
    "been if more when will would who so no out up into than them only its time "
    "some could these two may then do first any my now such like our over even "
    "most made after also did many before must through years where much your way "
    "well down should because each just those people how too little state good "
    "very make world still own see work long get here between both life value "
    "index buffer queue worker token stream route model cache config request "
    "response handler client server session record batch limit retry timeout "
    "backend replica deploy metric event parser schema field result error status"
).split()


# --- Sampling -----------------------------------------------------------------


def stratified(
    hist: list[tuple[int, int]], floor: int, n: int, rng: random.Random
) -> list[int]:
    """n samples from the histogram, one per equal-probability stratum."""
    total = sum(c for _, c in hist)
    edges = [floor] + [e for e, _ in hist]
    cum = []
    acc = 0
    for _, c in hist:
        acc += c
        cum.append(acc / total)
    out = []
    for i in range(n):
        u = (i + rng.random()) / n
        b = min(bisect.bisect_left(cum, u), len(hist) - 1)
        lo, hi = edges[b], edges[b + 1]
        prev = cum[b - 1] if b else 0.0
        frac = (u - prev) / (cum[b] - prev)  # position inside the bucket
        out.append(round(math.exp(math.log(lo) + frac * (math.log(hi) - math.log(lo)))))
    rng.shuffle(out)
    return out


# --- Text ---------------------------------------------------------------------


class Tokens:
    """Exact counting/truncation with tiktoken if available, else an estimate."""

    def __init__(self) -> None:
        try:
            import tiktoken  # type: ignore[import-not-found,unused-ignore]

            self.enc: Any = tiktoken.get_encoding("o200k_base")
        except ImportError:
            self.enc = None

    def count(self, text: str) -> int:
        if self.enc is not None:
            return len(self.enc.encode(text, disallowed_special=()))
        return math.ceil(len(text) / CHARS_PER_TOKEN)

    def cut(self, text: str, n: int) -> str:
        if self.enc is not None:
            ids = self.enc.encode(text, disallowed_special=())
            return str(self.enc.decode(ids[:n]))
        return text[: int(n * CHARS_PER_TOKEN)]


def _ident(rng: random.Random, parts: int = 2) -> str:
    return "_".join(rng.choice(_WORDS) for _ in range(parts))


def _sentence(rng: random.Random, lo: int = 6, hi: int = 18) -> str:
    words = [rng.choice(_WORDS) for _ in range(rng.randint(lo, hi))]
    return " ".join(words).capitalize() + "."


def _python_file(rng: random.Random, approx_chars: int) -> str:
    lines = [f'"""{_sentence(rng)}"""', "", "import asyncio", "import json", ""]
    size = 0
    while size < approx_chars:
        cls = _ident(rng).title().replace("_", "")
        block = [f"class {cls}:", f'    """{_sentence(rng, 10, 25)}"""', ""]
        for _ in range(rng.randint(2, 6)):
            fn, a, b, c = _ident(rng), _ident(rng, 1), _ident(rng, 1), _ident(rng)
            block += [
                f"    async def {fn}(self, {a}: str, {b}: int = {rng.randint(0, 512)}) -> dict:",
                f'        """{_sentence(rng)}"""',
                f"        {c} = self.{_ident(rng)}.get({a!r}, {b})",
                f"        if {c} is None or len({c}) > {rng.randint(1, 4096)}:",
                f'            raise ValueError(f"{_sentence(rng, 3, 8)} {{{a}}}")',
                f"        for {a}_item in {c}:",
                f"            await self.{_ident(rng)}({a}_item, timeout={rng.random() * 30:.1f})",
                f"        # {_sentence(rng)}",
                f'        return {{"{_ident(rng, 1)}": {c}, "{_ident(rng, 1)}": {b}}}',
                "",
            ]
        text = "\n".join(block) + "\n"
        lines.append(text)
        size += len(text)
    return "\n".join(lines)


def _markdown_file(rng: random.Random, approx_chars: int) -> str:
    parts, size = [], 0
    while size < approx_chars:
        para = (
            f"## {_sentence(rng, 2, 5)[:-1]}\n\n"
            + " ".join(_sentence(rng) for _ in range(rng.randint(3, 8)))
            + "\n\n"
            + "\n".join(f"- {_sentence(rng, 4, 10)}" for _ in range(rng.randint(2, 5)))
        )
        parts.append(para)
        size += len(para)
    return "\n\n".join(parts)


def _path(rng: random.Random, ext: str) -> str:
    dirs = "/".join(_ident(rng, 1) for _ in range(rng.randint(1, 3)))
    return f"src/{dirs}/{_ident(rng)}.{ext}"


INSTRUCTIONS_TOKENS = 2_000


def build_instructions(tok: Tokens) -> str:
    """The shared system prompt, ~2k tokens, identical for every request."""
    rng = random.Random(12345)
    head = (
        "You are a coding agent running in a terminal on the user's computer. You "
        "work in the user's repository: read files, run commands, edit code and "
        "explain what you did. Be precise, safe and helpful.\n\n"
        "# Tools\n\n"
        "- shell: run a command and return its stdout, stderr and exit code.\n"
        "- apply_patch: edit files with a unified patch.\n"
        "- update_plan: keep a short step-by-step plan for multi-step tasks.\n\n"
        "# Guidelines\n\n"
    )
    body = "\n".join(f"- {_sentence(rng, 12, 30)}" for _ in range(400))
    return tok.cut(head + body, INSTRUCTIONS_TOKENS)


def build_input(
    rng: random.Random, tok: Tokens, budget: int, osl: int
) -> list[dict[str, str]]:
    """A conversation of about `budget` tokens asking for about `osl` tokens."""
    words = max(50, int(osl * 0.7))
    task = (
        f"In this repository, {_sentence(rng, 10, 20).lower()} Then "
        f"{_sentence(rng, 8, 16).lower()} Read the relevant files first."
    )
    final = (
        "Using everything above, write the complete deliverable now: the full "
        "rewritten modules with all code, tests and a detailed explanation of "
        f"each change. Be exhaustive; aim for about {words} words and do not "
        "stop early or summarize."
    )
    msgs = [{"role": "user", "content": task}]
    remaining = budget - tok.count(task) - tok.count(final) - 8
    turns = max(1, min(40, remaining // 4_000))
    per_turn = max(1, remaining // turns)
    for _ in range(turns):
        ext = rng.choice(["py", "py", "py", "md"])
        path = _path(rng, ext)
        say = f"I'll inspect `{path}` to see how {_sentence(rng, 4, 10).lower()}"
        cmd = f"$ sed -n '1,{rng.randint(200, 2000)}p' {path}\n"
        room = per_turn - tok.count(say) - tok.count(cmd) - 8
        if room <= 0:
            break
        maker = _python_file if ext == "py" else _markdown_file
        content = tok.cut(maker(rng, int(room * CHARS_PER_TOKEN * 1.3)), room)
        msgs += [
            {"role": "assistant", "content": say},
            {"role": "user", "content": cmd + content},
        ]
    msgs.append({"role": "user", "content": final})
    return msgs


# --- Main ---------------------------------------------------------------------


def _bucket_table(values: list[int], hist: list[tuple[int, int]]) -> str:
    total = sum(c for _, c in hist)
    edges = [e for e, _ in hist]
    got = [0] * len(edges)
    for v in values:
        got[min(bisect.bisect_left(edges, v), len(edges) - 1)] += 1
    rows = [f"  {'<= edge':>10} {'target %':>9} {'synth %':>8}"]
    for (edge, c), g in zip(hist, got):
        rows.append(
            f"  {edge:>10,} {100 * c / total:8.1f}% {100 * g / len(values):7.1f}%"
        )
    return "\n".join(rows)


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("-n", type=int, default=100, help="number of requests")
    p.add_argument(
        "--model",
        default="openai/gpt-oss-120b",
        help="'model' in each body (responses_blast --model overrides it)",
    )
    p.add_argument(
        "--max-context",
        type=int,
        default=131_072,
        help="input + output must fit in this many tokens",
    )
    p.add_argument(
        "--min-output",
        type=int,
        default=256,
        help="output tokens kept when the context is tight",
    )
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--out", default="loadtest-runs/synth-responses.jsonl")
    args = p.parse_args()

    rng = random.Random(args.seed)
    tok = Tokens()
    isl = stratified(ISL_HIST, ISL_FLOOR, args.n, rng)
    osl = stratified(OSL_HIST, OSL_FLOOR, args.n, rng)
    instructions = build_instructions(tok)
    n_instr = tok.count(instructions)

    clamped = 0
    rows = []
    for i, (want_in, want_out) in enumerate(zip(isl, osl)):
        isl_i = max(want_in, n_instr + 300)
        isl_i = min(isl_i, args.max_context - args.min_output)
        osl_i = max(min(want_out, args.max_context - isl_i), 1)
        clamped += (isl_i, osl_i) != (want_in, want_out)
        r = random.Random(args.seed * 7919 + i)
        body = {
            "model": args.model,
            "instructions": instructions,
            "input": build_input(r, tok, isl_i - n_instr, osl_i),
            "max_output_tokens": osl_i,
            "stream": True,
            "store": False,
        }
        rows.append({"isl": isl_i, "osl": osl_i, "body": body})

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")

    isls = [r["isl"] for r in rows]
    osls = [r["osl"] for r in rows]
    if tok.enc is not None:

        def actual(body: dict[str, Any]) -> int:
            return tok.count(body["instructions"]) + sum(
                tok.count(m["content"]) for m in body["input"]
            )

        err = [actual(r["body"]) / r["isl"] - 1 for r in rows]
        check = f"measured input / target: worst {max(err, key=abs):+.1%}"
    else:
        check = "tiktoken not installed: lengths are estimates (~±15%)"
    print(
        f"wrote {len(rows)} requests to {out} ({out.stat().st_size / 1e6:.1f} MB)\n"
        f"shared instructions: {n_instr} tokens; {check}\n"
        f"{clamped} requests clamped to --max-context {args.max_context:,}\n"
        f"ISL median {statistics.median(isls):,.0f}, max {max(isls):,}\n"
        + _bucket_table(isls, ISL_HIST)
        + f"\nOSL median {statistics.median(osls):,.0f}, max {max(osls):,}\n"
        + _bucket_table(osls, OSL_HIST)
    )


if __name__ == "__main__":
    main()
