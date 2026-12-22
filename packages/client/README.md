# ALCF AI Inference Service SDK

`alcf-ai` is the Python SDK and command line tool for the ALCF Inference
Gateway.  It authenticates with Globus, discovers the models you can use, and
sends requests to the gateway's OpenAI-compatible and Anthropic-compatible
endpoints.

```bash
# Log in with Globus
uvx alcf-tokens login

# See what you can use:
uvx alcf-ai models ls

# Chat (streams by default):
uvx alcf-ai chat -m openai/gpt-oss-120b "How do I know Pi is irrational? Be concise."
```

**Contents:**
[Command line usage](#command-line-usage) ·
[Data staging](#data-staging) ·
[Coding agents](#coding-agents) ·
[SDK usage](#sdk-usage) ·
[Calling the HTTP API directly](#calling-the-http-api-directly) ·
[Using an alternate service URL](#using-an-alternate-service-url)

## Command line usage

### Auth

Logging in is handled by [`alcf-tokens`](https://pypi.org/project/alcf-tokens/),
the shared ALCF CLI: one interactive login issues tokens for several ALCF services, and
`alcf-ai` reads the tokens it cached.

```bash
uvx alcf-tokens login                  # interactive Globus login (cached refresh token)
uvx alcf-tokens test-token inference   # check the gateway accepts your token
token=$(uvx alcf-tokens get-token inference)   # for curl / other SDKs

uvx alcf-ai whoami                     # the identity the gateway sees
```

Running SAM3 or DINOv3 needs one more login option, covered in
[Data staging](#data-staging).

Use the token with any OpenAI-compatible tool:

```bash
curl -H "Authorization: Bearer $token" \
  https://inference-api.alcf.anl.gov/api/federated/v1/models | jq
```

### Discovering models

```bash
uvx alcf-ai models ls                      # endpoints, context window, live state
uvx alcf-ai models ls --endpoint responses # only models supporting an endpoint
uvx alcf-ai models get openai/gpt-oss-120b # limits, capabilities, deployments
uvx alcf-ai deployments ls                 # every deployment with its state
uvx alcf-ai deployments get sophia/openai/gpt-oss-120b   # replicas of a pilot deployment
uvx alcf-ai clusters ls
uvx alcf-ai access-groups ls
```

Every listing command accepts `--json` to print the raw catalog records.

### Cold starts

Models that run in HPC jobs start on demand.  A request to a model with no
running replica gets a `503` that carries a startup ETA; `alcf-ai` shows the
countdown and retries automatically (`--no-wait` to fail fast instead).

To trigger a start and wait for it explicitly:

```bash
uvx alcf-ai models warmup openai/gpt-oss-120b
# ⠋ openai/gpt-oss-120b is starting · ready in ~137s
# openai/gpt-oss-120b is ready (waited 141s)
```

### Chat with an LLM

```bash
uvx alcf-ai chat --help

# Chat Completions (default), Responses, or Anthropic Messages:
uvx alcf-ai chat -m openai/gpt-oss-120b --api responses "Summarize the plot of Dune."
uvx alcf-ai chat -m openai/gpt-oss-120b --api messages --show-reasoning "Why is the sky blue?"

# Non-streaming renders Markdown; --json prints the raw response:
uvx alcf-ai chat -m google/gemma-4-31B-it --no-stream --temp 0.3 -n 200 "What is KL divergence?"

# Pipe a file in, apply an instruction, pin a deployment:
cat notes.md | uvx alcf-ai chat -s "Fix the grammar" -d sophia/openai/gpt-oss-120b

# Embeddings:
uvx alcf-ai embed -m my/embedding-model "first text" "second text"
```

Without `--model`, `ALCF_AI_MODEL` is used when set; otherwise the shared
`mistral-large-4` default on Tara is selected through federation. If that
built-in model is unavailable, the first chat-capable catalog model is used.
Explicit `--model` takes precedence over both. Without `--api`, the first
dialect the model supports is used (Chat Completions, then Responses, then
Messages).

### Data staging

Task models such as [SAM3](#segment-images-with-sam3) and
[DINOv3](#segment-images-with-dinov3) run on ALCF clusters and read only from
your **staging area**. That is a private directory the gateway creates for you
on the inference data-staging Globus collection. Inputs go in before inference
and results come out after. The `sam3` and `dinov3` commands do both for you.
Data moves in one of two ways:

| Where your data is | How it moves | What you pass |
| --- | --- | --- |
| On this machine (no Globus software needed) | HTTPS upload and download | nothing: this is the default |
| On a Globus collection: [Globus Connect Personal](https://www.globus.org/globus-connect-personal) on this machine, or your institution's collection | Globus Transfer | `--from-collection-id` / `--to-collection-id` |

HTTPS is the simplest option for single files and small folders. For large or
many-file datasets, use Globus Transfer, which is faster and retries on its own.
A collection's UUID is shown on its page in the
[Globus web app](https://app.globus.org/collections).

**1. Log in once with every collection you use.** Always include the staging
collection with `:https`. Each login replaces the previous one's consents, so
list every collection again whenever you add one:

```bash
STAGING=96c7390b-a3e8-4dd4-a327-1af7d143283e   # the inference data-staging collection

# HTTPS only:
uvx alcf-tokens login --authorize-transfer $STAGING:https

# Plus your own Globus collection (repeat --authorize-transfer for more):
uvx alcf-tokens login --authorize-transfer $STAGING:https \
                      --authorize-transfer $MY_COLLECTION
```

Append `:data_access` to collections that require it, which includes most
institutional collections (`$MY_COLLECTION:data_access`). Globus Connect
Personal does not need it. The ALCF aliases `home`, `eagle` and `flare` already
include it, so `--authorize-transfer home` authorizes your ALCF home directory.
See the
[alcf-tokens README](https://github.com/argonne-lcf/alcf-tokens#authorizing-collections)
for details.

**2. Move data.** The `staging` commands work like `cp`, with paths relative to
your staging area. They are handy for checking your setup, or for staging data
before calling a task model from the SDK:

```bash
uvx alcf-ai staging info                     # your staging area, and its path on the clusters

# HTTPS, to and from this machine:
uvx alcf-ai staging upload hello.txt         # -> hello.txt in your staging area
uvx alcf-ai staging upload -r images inputs/images
uvx alcf-ai staging ls inputs
uvx alcf-ai staging download hello.txt hello-copy.txt

# Globus Transfer, to and from a collection:
uvx alcf-ai staging upload -r /data/images inputs/images --from-collection-id $MY_COLLECTION
uvx alcf-ai staging download -r inputs/images /data/images-copy --to-collection-id $MY_COLLECTION
```

With a collection, paths are as that collection sees them. A relative path is
taken from your current directory, which is right for Globus Connect Personal
on this machine. Directories need `-r`.

The `sam3` and `dinov3` commands take the same options. Input comes in from
`--from-collection-id`, or over HTTPS if you don't give one. Results go back to
`--to-collection-id`, which defaults to the input's collection, and otherwise
download over HTTPS beside the input.

### Segment images with SAM3

Segment a single image by text prompt with [Meta SAM3](https://github.com/facebookresearch/sam3).
The image is uploaded for you, and the result comes back in the response.
Task models only read from your staging area, so download a remote image
first:

```bash
curl -sLO https://raw.githubusercontent.com/masalim2/sam3-service/refs/heads/main/examples/images/groceries.jpg
uvx alcf-ai sam3 submit-image groceries.jpg "Baguette" \
  -o result.json --save-labelmap labels.npy

# Render masks + boxes to a PNG (numpy/matplotlib live in the script, not the SDK):
uv run scripts/sam3_preview.py image groceries.jpg result.json labels.npy preview.png
```

For high throughput, bundle images and prompts into WebDataset shards with
`scripts/sam3_create_webdataset.py`, then submit each shard. Each results tar
comes back next to its shard (`shard-00004.results.tar`):

```bash
uv run scripts/sam3_create_webdataset.py /path/to/tiff-stack .tiff \
    "Phloem Fibers" "Hydrated Xylem vessels" "Air-based Pith cells" \
    --output-dir test-wds --shard-size 100 --num-workers 4

# These are SYNAPS-I images, so use the SYNAPS-I fine-tune (see below).
# Add --from-collection-id $MY_COLLECTION to move the shards with Globus instead.
for f in test-wds/*.tar; do
  uvx alcf-ai sam3 submit-batch $f --model sam3-synaps-i >> batch-inference.log 2>&1 &
done
wait

uv run scripts/sam3_preview.py batch test-wds/shard-00004.tar test-wds/shard-00004.results.tar
```

#### Fine-tuned SAM3

Each set of SAM3 weights is its own catalog model with the same API, so you
choose a fine-tune by choosing its model:

| Model           | Weights                         |
| --------------- | ------------------------------- |
| `sam3`          | Base Meta SAM3 (the default)    |
| `sam3-synaps-i` | Fine-tuned for SYNAPS-I imaging |

Pass `--model` to either `sam3` command, or `model=` in the SDK:

```bash
uvx alcf-ai sam3 submit-image slice.tiff "Phloem Fibers" --model sam3-synaps-i
```

```python
client.sam3.submit_image(path, "Phloem Fibers", model="sam3-synaps-i")
```

`uvx alcf-ai models ls --endpoint promptable-segmentation` lists the SAM3
models you can use.

### Segment images with DINOv3

[DINOv3](https://github.com/facebookresearch/dinov3) segments a **whole folder
of images at once**. The folder is staged in, the GPU dataloader batches over
every image in it, and the results folder (semantic masks, plus optional
overlays) comes back next to the input folder:

```bash
uvx alcf-ai dinov3 submit /path/to/image-folder --save-overlay

# Large folders: move them with Globus instead of HTTPS.
uvx alcf-ai dinov3 submit /path/to/image-folder --from-collection-id $MY_COLLECTION
```

One folder is one request, so shard large datasets into subfolders and submit
them concurrently (see the SDK example below).

Both wrappers take `--model` to target a differently named catalog entry.
Model weights are fixed when a server launches, so a fine-tune is served as its
own catalog model and selected with `--model` (as with
[`sam3-synaps-i`](#fine-tuned-sam3)). DINOv3's `--checkpoint` picks one of the
checkpoints its server was launched with, by name (never a path).

### Coding agents

Register the gateway as a model provider in opencode, pi, Codex, Claude Code,
or Aider. Model entries carry the context window and capabilities published by
the catalog; the first `-m` model is the agent's default:

```bash
uvx alcf-ai agent configure opencode
uvx alcf-ai agent configure codex -m openai/gpt-oss-120b
uvx alcf-ai agent configure pi
uvx alcf-ai agent configure claude -m openai/gpt-oss-120b
```

The coding-agent default is `mistral-large-4` on Tara, selected through the
federated catalog. `$ALCF_AI_MODEL` overrides that shared default and an
explicit `--model` takes precedence. Configuration without `--model` still
includes every compatible model, with the shared default first.

Codex and Claude Code create a reusable profile named `alcf` by default.
Codex profiles live at `$CODEX_HOME/alcf.config.toml` (usually
`~/.codex/alcf.config.toml`) and need Codex 0.134 or newer. Claude profiles
live at `~/.claude/profiles/alcf.json`. Use `--profile NAME` to choose another
name, or `--no-profile` to update the normal base settings instead. Existing
configuration changes prompt for approval and are backed up first; pass
`--yes` to approve all overwrites non-interactively.

Launch an agent without editing its configuration files by passing environment
and command-line overrides directly:

```bash
uvx alcf-ai agent run opencode -m openai/gpt-oss-120b
uvx alcf-ai agent run aider -m openai/gpt-oss-120b
uvx alcf-ai agent run codex --profile alcf
uvx alcf-ai agent run claude --profile alcf
```

Use `--profile` only with Codex or Claude Code, and do not combine it with
`--default-model`; repeat `agent configure --model ... --profile ...` to change
a profile's model. Arguments after `--` are forwarded to the agent, for example
`agent run aider -m openai/gpt-oss-120b -- --yes-always`.

#### Custom provider IDs

Use `--provider-id` to set an exact provider ID for OpenCode, pi, and Codex. The
option works with `agent configure` for all three harnesses and with `agent run`
for OpenCode and Codex. Existing IDs remain unchanged when the option is omitted.

```bash
uvx alcf-ai agent configure opencode --provider-id alcf-federated
uvx alcf-ai agent configure pi --provider-id alcf-federated
uvx alcf-ai agent configure codex --provider-id alcf-federated
uvx alcf-ai agent run opencode --provider-id alcf-federated
uvx alcf-ai agent run codex --provider-id alcf-federated
```

OpenCode configures its token-refresh plugin to match the exact custom ID.
Codex uses `<provider-id>-chat` for chat-only models because each provider has a
fixed wire API. For a native Codex profile, set the ID with `agent configure
codex` rather than combining it with `agent run codex --profile`.

Provider IDs must be non-empty and cannot contain whitespace or `/`. Claude and
Aider do not generate named provider IDs and do not accept this option.

Agents refresh their access token by running `alcf-tokens get-token inference`
(or `alcf-ai auth get-access-token`); run `alcf-tokens login` when the refresh
token expires. If neither command can be found, the current token is embedded
instead and you must re-run `agent configure` when it expires.

Claude Code, Codex, OpenCode, and pi supply their native session-affinity
headers when available, letting backends reuse prompt caches across related
requests. The gateway recognizes `X-Claude-Code-Session-Id`, `session-id`,
`thread-id`, `X-Session-Id`, `x-session-affinity`, and
`x-opencode-session`. Open WebUI can supply `X-OpenWebUI-Chat-Id` on its
supported upstream connections when user information forwarding is enabled.

### Installing the latest client version

```bash
uvx alcf-ai@latest version
```

## SDK usage

```bash
uv run --with alcf-ai python
```

```python
from alcf_ai import InferenceClient

client = InferenceClient()  # uses the cached Globus login

# Catalog:
for model in client.catalog.models():
    print(model.name, model.supported_endpoints, model.max_model_len)

# Chat Completions / Responses / Anthropic Messages, unary or streaming:
body = client.inference.chat_completions(
    "openai/gpt-oss-120b", [{"role": "user", "content": "Hello there!"}]
)
for event in client.inference.responses("openai/gpt-oss-120b", "Hello", stream=True):
    print(event.json())

# Pin a deployment instead of letting the gateway choose:
client.deployment("sophia/openai/gpt-oss-120b").messages(
    "openai/gpt-oss-120b", [{"role": "user", "content": "Hi"}], max_tokens=64
)

# Direct non-LLM request (backend-specific fields pass through):
result = client.inference.post(
    "promptable-segmentation",
    {
        "model": "sam3",
        "inference_type": "single-image",
        "data_uri": "...",
        "single_image_prompt": "Baguette",
    },
)

# Wait through a cold start, reporting the ETA:
client.inference.warmup("openai/gpt-oss-120b", on_status=lambda s: print(s.eta_remaining_sec))
```

Errors are raised as the same typed exceptions the gateway uses
(`first_common.errors`): a cold-start `ServiceUnavailable` carries
`info["startup_eta_sec"]`, and `alcf_ai.StartupStatus.from_error(exc)` turns it
into a countdown.

### Data staging and task models

`client.staging` moves data the same two ways as the CLI: name a collection to
use Globus Transfer, or leave it out to use HTTPS from this machine. Paths in
the staging area are relative to it. `remote_path()` gives the path a task
model expects.

```python
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from alcf_ai import InferenceClient

client = InferenceClient()
staging = client.staging

# HTTPS, to and from this machine:
staging.stage_in(Path("hello.txt"), Path("inputs/hello.txt"))
staging.stage_out(Path("inputs/hello.txt"), Path("hello-copy.txt"))
staging.ls("inputs")

# SAM3 on a single image:
stagein = staging.stage_in(Path("photo.jpg"), Path("photo.jpg"))
result = client.sam3.submit_image(staging.remote_path(stagein), "Baguette")
result.save_labelmap(Path("labels.npy"))

# DINOv3 over pre-sharded subfolders on your Globus collection, run concurrently:
MY_COLLECTION = "your Globus collection UUID"

def run_shard(shard_dir: Path) -> str:
    stagein = staging.stage_in(
        shard_dir, Path(shard_dir.name), from_collection_id=MY_COLLECTION, recursive=True
    )
    result = client.dinov3.submit(staging.remote_path(stagein), save_overlay=True)
    results_dirname = Path(result.mask_dir).parent.name
    staging.stage_out(
        Path(results_dirname),
        shard_dir.with_name(results_dirname),
        to_collection_id=MY_COLLECTION,
        recursive=True,
    )
    return result.mask_dir

shards = sorted(p for p in Path("/path/to/dataset").iterdir() if p.is_dir())
with ThreadPoolExecutor(max_workers=8) as pool:
    for future in as_completed([pool.submit(run_shard, s) for s in shards]):
        print(future.result())
```

If Globus briefly can't reach the staging collection, the gateway answers 503
and `alcf-ai` retries for you.

### Official SDK clients

```python
oai = client.openai            # openai.OpenAI bound to /api/federated/v1, reusing your auth
oai.chat.completions.create(model="openai/gpt-oss-120b", messages=[...])

anthropic = client.anthropic   # requires `pip install anthropic`
anthropic.messages.create(model="openai/gpt-oss-120b", max_tokens=64, messages=[...])
```

### Timeouts

The client allows 900 seconds of inactivity per response read, which covers a
long silent prefill on a large prompt. It is not a limit on the whole request:
a stream that keeps producing tokens may run as long as it needs. Connecting
and sending time out after 10 seconds. To change these, pass an `httpx`
timeout:

```python
from httpx import Timeout
client = InferenceClient(timeout=Timeout(10.0, read=900.0))
```

The CLI's `chat --timeout` is different: it controls how long to wait through a
**cold start**. If you call the gateway through another SDK or proxy, give it a
similarly long read timeout.

## Calling the HTTP API directly

Any HTTP client or official SDK works with the gateway. Authenticate with a
bearer token from `alcf-tokens get-token inference`. Tokens expire, so fetch a
fresh one rather than storing it.

| Base URL | Use |
|---|---|
| `https://inference-api.alcf.anl.gov/api/federated/v1` | Inference. The gateway chooses among every deployment of the model you name. |
| `https://inference-api.alcf.anl.gov/api/deployments/{deployment}/v1` | Inference pinned to one deployment. Write the deployment name with `/` replaced by `~`, for example `sophia~openai~gpt-oss-120b`. |
| `https://inference-api.alcf.anl.gov/api/catalog/v1` | The catalog: `models`, `deployments/pilot`, `deployments/static`, `clusters`, `access-groups` |

Point an official SDK at an inference URL. The OpenAI SDK takes the URL as
shown. The Anthropic SDK adds `/v1/messages` itself, so leave off the final
`/v1`:

```python
from openai import OpenAI
oai = OpenAI(base_url="https://inference-api.alcf.anl.gov/api/federated/v1", api_key=token)

from anthropic import Anthropic
claude = Anthropic(base_url="https://inference-api.alcf.anl.gov/api/federated", auth_token=token)
```

The inference endpoints are `chat/completions`, `responses`, `messages`,
`embeddings`, and `models`, plus task endpoints such as
`promptable-segmentation` for task models. Which ones a model supports is shown
by `alcf-ai models get`. Requests and responses are passed to and from the
model server unchanged, so each API behaves as its official documentation
describes.

**Sessions.** Send `X-ALCF-Session-ID` with the same value on related requests,
such as the turns of one agent session. On models configured for it, the
gateway then prefers to send them to the same backend, which can reuse its
prompt cache.

**Status codes:**

| Status | Meaning | What to do |
|---|---|---|
| 401 / 403 | Missing or expired token, or no access to this model | Refresh your login; check `alcf-ai access-groups ls` |
| 404 | No such model or deployment | Check `alcf-ai models ls` |
| 410 | The model, or this deployment of it, was retired | `error.info` may name a replacement model and base URL |
| 413 | The request body is over 20 MB | Send large inputs through [data staging](#data-staging) instead of inline |
| 429 + `Retry-After` | You exceeded your rate or concurrency limit for this model | Wait `Retry-After` seconds. Limits are per user and per model (`alcf-ai models get`). |
| 429 "from your IP address" | Too many requests per second from one address | Slow down; this limit is site-wide, not per model |
| 503 + `Retry-After` | The model is starting (cold start) or fully busy | Retry after the delay. During a cold start `error.info.startup_eta_sec` estimates when it will be ready. |
| 503 with a maintenance message | The cluster, or the whole service, is down for maintenance | `alcf-ai clusters ls` shows each cluster's notice. Federated requests still reach the model on other clusters. |
| 503, no `Retry-After` | Nothing serves the model and none can start now (`startup_blocked`; reasons in `error.info`) | Retrying soon will not help; try another model or ask the administrators |
| 502 / 504 | The model failed, or timed out, on every attempt | Retry later; report it if it persists |
| 500 | A gateway error | Report it, quoting `error.error_id` from the response body |

Stock OpenAI and Anthropic SDKs honor `Retry-After` on their own. Model
servers' own 4xx errors (for example, a prompt longer than the context window)
are returned unchanged.

**Legacy v1 routes.** For clients written against FIRST v1, the gateway still
serves the old `/resource_server/{cluster}/{framework}/v1/...` routes. They are
deprecated; move to the `/api` routes above. The
[v1 appendix](https://github.com/argonne-lcf/FIRST/blob/main/docs/appendix-v1-migration.md)
maps each old route to its replacement.

## Using an alternate service URL

The client defaults to <https://inference-api.alcf.anl.gov/api>.  The URL includes the
`/api` prefix.  Override it with:

1. the `inference_base_url` environment variable (also read from `.env`),
2. `alcf-ai --base-url http://localhost:8000/api ...` on the command line, or
3. `InferenceClient(base_url="...")` in Python.
