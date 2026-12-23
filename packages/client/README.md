# alcf-ai

Chat with, build on, and run agents against the open models hosted by the
[ALCF Inference Service](https://docs.alcf.anl.gov/services/inference-endpoints/).
You need an ALCF account or a supported institutional login, and
[uv](https://docs.astral.sh/uv/getting-started/installation/) (or see
[Installation](#installation) for pip and pipx).

```bash
uvx alcf-tokens login inference                 # 1. log in with Globus
uvx alcf-ai models ls                           # 2. see which models are ready
uvx alcf-ai chat "Why is pi irrational?"        # 3. chat
uvx alcf-ai agent run claude -m nemochonk-flash # 4. start a coding agent (or opencode, codex, aider)
```

![Claude Code running on an ALCF-hosted model, started with alcf-ai agent run claude](https://raw.githubusercontent.com/argonne-lcf/FIRST/main/packages/client/docs/images/agent.png)

Add `-m MODEL` to `chat` or `agent run` to choose a model.

`agent run` leaves the agent's own settings files alone, so it is safe to try
next to an existing setup.

**More:**
[Installation](#installation) ·
[Login and tokens](#login-and-tokens) ·
[Models](#models) ·
[Chat](#chat) ·
[Coding agents](#coding-agents) ·
[Limits and errors](#limits-and-errors) ·
[Upgrading from 0.x](#upgrading-from-alcf-ai-0x) ·
[Python SDK](#sdk-usage) ·
[HTTP API](#calling-the-http-api-directly) ·
[Data staging](#data-staging) ·
[SAM3](#segment-images-with-sam3) ·
[DINOv3](#segment-images-with-dinov3)

## Installation

`uvx` runs the latest release without installing it, once uv has fetched it;
`uvx alcf-ai@latest` checks for a newer one. To install the commands instead,
use any Python package manager with Python 3.11 or newer, and leave out `uvx`
in the examples on this page:

```bash
uv tool install alcf-ai && uv tool install alcf-tokens
pipx install alcf-ai alcf-tokens
pip install alcf-ai alcf-tokens     # in an activated environment
```

`alcf-ai --version` prints the installed version. Every command has its own
`--help`, such as `alcf-ai models ls --help`.

## Login and tokens

[`alcf-tokens`](https://pypi.org/project/alcf-tokens/) is the shared ALCF login
tool. `alcf-ai`, the Python SDK, and the coding agents all use the login it
saves, and refresh access tokens as needed.

```bash
uvx alcf-tokens login inference               # log in with Globus
uvx alcf-tokens test-token inference          # check that the gateway accepts your login
uvx alcf-ai whoami                            # the identity the gateway sees
uvx alcf-tokens clear-tokens                  # remove the saved tokens

token=$(uvx alcf-tokens get-token inference)  # for curl and other SDKs
curl -H "Authorization: Bearer $token" \
  https://inference-api.alcf.anl.gov/api/federated/v1/models | jq
```

`login inference` asks only for access to the inference service. Without a
service name, `alcf-tokens login` covers every service in
`alcf-tokens list-services`, such as Globus Compute and the IRI API. The same
commands are available as `alcf-ai auth`. Moving data with Globus needs
[one more permission](#data-staging).

## Models

![Output of alcf-ai models ls](https://raw.githubusercontent.com/argonne-lcf/FIRST/main/packages/client/docs/images/models-ls.png)

```bash
uvx alcf-ai models ls                       # models, status, context window, features
uvx alcf-ai models ls --endpoint responses  # only models supporting an endpoint
uvx alcf-ai models get openai/gpt-oss-120b  # your limits, capabilities, deployments
uvx alcf-ai deployments ls                  # each copy of a model on each cluster
uvx alcf-ai deployments ls -m openai/gpt-oss-120b            # only one model's copies
uvx alcf-ai deployments get sophia/openai/gpt-oss-120b       # one copy, with replica counts
uvx alcf-ai clusters ls                     # cluster health and maintenance notices
uvx alcf-ai access-groups ls                # restricted models you can use
```

Every listing command accepts `--json` for the raw catalog records.

### Federated by default

Name a model and the gateway picks a deployment of it, balancing load and
failing over between clusters. To use one particular deployment instead, take
its name from `models get` or `deployments ls` and pass `-d`:

```bash
uvx alcf-ai chat -d sophia/openai/gpt-oss-120b "Hello!"
uvx alcf-ai agent run opencode -d sophia/openai/gpt-oss-120b
```

A pinned deployment has no failover.

### Cold starts

A model listed as `offline` usually starts when you send it a request. Until it
is ready the gateway answers `503` with an estimate; `alcf-ai chat` shows the
countdown and retries for up to 30 minutes (`--timeout SECONDS` changes that, and
`--no-wait` fails right away instead). To start a model ahead of time:

```bash
uvx alcf-ai models warmup openai/gpt-oss-120b
```

## Chat

```bash
# Pick a model, and an API: Chat Completions (default), Responses, or Anthropic Messages
uvx alcf-ai chat -m openai/gpt-oss-120b --api responses "Summarize the plot of Dune."
uvx alcf-ai chat -m openai/gpt-oss-120b --show-reasoning "Why is the sky blue?"

# Pipe in a file and give an instruction:
cat notes.md | uvx alcf-ai chat -s "Fix the grammar"

# --no-stream renders Markdown; --json prints the raw response:
uvx alcf-ai chat -m google/gemma-4-31B-it --no-stream --temp 0.3 -n 200 "What is KL divergence?"

# Embeddings, printed as JSON in the OpenAI format:
uvx alcf-ai embed -m google/embeddinggemma-300m "first text" "second text"
```

| Option | Description |
|---|---|
| `-m`, `--model` | Model name or alias. |
| `-d`, `--deployment` | Use one deployment. Its model is used if you leave out `-m`. |
| `--api` | `chat`, `responses`, or `messages`. By default, the first of these the model supports. |
| `-s`, `--system` | System prompt: an instruction to apply to the input. |
| `-i`, `--input-file` | Read more input from a file. |
| `-t`, `--temp` | Sampling temperature. |
| `-n`, `--max-tokens` | Most tokens to generate, including reasoning. |
| `--show-reasoning` | Print the model's reasoning when it is provided separately. |
| `--no-stream` | Wait for the whole response, then render it as Markdown. |
| `--json` | Print the raw response. Turns streaming off. |

The message is made of the piped input, then the `--input-file` contents, then
the prompt.

Without `-m`, `chat` and the agent commands use `$ALCF_AI_MODEL` if it is set,
then `nemochonk-flash`, then the first chat model available to you.

## Coding agents

There are two ways to connect an agent. Both use the federated endpoints and
refresh your access token automatically.

| | `agent run` | `agent configure` |
|---|---|---|
| Use it to | Try a model, or switch models per session | Start the agent with its own command from now on |
| Changes the agent's settings files | No | Yes, after asking and making a backup |
| Agents | `claude`, `opencode`, `codex`, `aider` | `claude`, `opencode`, `codex`, `pi` |

```bash
uvx alcf-ai agent run opencode -m openai/gpt-oss-120b
uvx alcf-ai agent run claude -- --continue      # arguments after -- go to the agent

uvx alcf-ai agent configure opencode            # every compatible model
uvx alcf-ai agent configure codex -m mistral-large-4 -m openai/gpt-oss-120b  # the first is the default
```

Without `-m`, `agent configure` keeps the default model the agent already has.

`agent configure` prints what it wrote and how to start the agent:

| Agent | What is written | Start it with |
|---|---|---|
| Claude Code | `~/.claude/profiles/alcf.json` | `claude --settings ~/.claude/profiles/alcf.json` |
| Codex (0.134 or newer) | `~/.codex/alcf.config.toml` | `codex --profile alcf` |
| OpenCode | A provider in your OpenCode config | `opencode -m alcf-inference-service-federated/MODEL` |
| pi | A provider in `~/.pi/agent/models.json` | `pi --provider alcf-inference-service --model MODEL` |

For Claude Code and Codex, `--profile NAME` writes a different profile and
`--no-profile` changes the agent's normal settings instead. `agent run claude
--profile NAME` (or `codex`) starts a saved profile. `--yes` skips the
confirmation prompts.

### Prompt caching

Agents send a session ID with each request, and the gateway uses it to prefer
the backend that already holds your conversation in its prompt cache. This needs
no setup in Claude Code, Codex, or OpenCode. In pi, version 0.80.7 or newer is
recommended: older versions are configured for Chat Completions, the only API
where they send a usable session ID. For your own code, see
[Sessions](#calling-the-http-api-directly).

### Custom provider IDs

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

### Tokens

Agents get tokens by running `alcf-tokens get-token inference` (or `alcf-ai auth
get-access-token`). If an agent reports an authentication error, run
`alcf-tokens login`. If neither command could be found during `agent configure`,
the current token is written into the configuration, and you must run the command
again when it expires.

## Upgrading from alcf-ai 0.x

You no longer choose a cluster: version 1.0 uses the
[federated endpoints](#federated-by-default).

| 0.x | 1.0 |
|---|---|
| `alcf-ai ls-models CLUSTER`, `alcf-ai ls-endpoints` | `alcf-ai models ls` |
| `alcf-ai ls-jobs CLUSTER` | `alcf-ai deployments ls` |
| `alcf-ai chat --cluster CLUSTER` | `alcf-ai chat`, or add `-d` to choose one deployment |
| `alcf-ai agent run --default-cluster CLUSTER` | `alcf-ai agent run`, or add `-d` to choose one deployment |
| `client.clusters("CLUSTER").openai` | `client.openai` |

**Coding agents.** Version 0.x set agents up with one provider per cluster,
using URLs that are now deprecated. Run `agent configure` again for each agent
you use:

```bash
uvx alcf-ai@latest agent configure opencode     # likewise codex, pi, claude
```

It replaces those providers with the federated one, moves your default model
over, and leaves other providers and settings as they were. If a setting names a
model that is not being configured, its provider is kept and named in a warning.
Old per-cluster Codex profiles are listed for you to delete.

## Limits and errors

![Output of alcf-ai models get](https://raw.githubusercontent.com/argonne-lcf/FIRST/main/packages/client/docs/images/models-get.png)

- **429: you reached one of your limits.** `alcf-ai models get MODEL` shows them.
  Wait for the time in `Retry-After`, or send fewer requests at once.
- **503: no capacity right now.** The model is starting, busy, or cannot start.
  With a `Retry-After`, retry after it. Without one, choose another model.

The full list is under [status codes](#calling-the-http-api-directly).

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

client.catalog.get_model("openai/gpt-oss-120b").limits
client.catalog.pilot_deployments()  # also: static_deployments(), clusters(), access_groups()

# Chat Completions / Responses / Anthropic Messages, streaming or unary:
for event in client.inference.responses("openai/gpt-oss-120b", "Hello", stream=True):
    print(event.json())
body = client.inference.chat_completions(
    "openai/gpt-oss-120b", [{"role": "user", "content": "Hello there!"}]
)
vectors = client.inference.embeddings("google/embeddinggemma-300m", ["first", "second"])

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

### Official SDK clients

```python
messages = [{"role": "user", "content": "Hello there!"}]

oai = client.openai            # openai.OpenAI bound to /api/federated/v1, reusing your auth
stream = oai.chat.completions.create(
    model="openai/gpt-oss-120b", messages=messages, stream=True
)
for chunk in stream:
    if chunk.choices:
        print(chunk.choices[0].delta.content or "", end="", flush=True)

anthropic = client.anthropic   # requires `pip install anthropic`
anthropic.messages.create(model="openai/gpt-oss-120b", max_tokens=256, messages=messages)
```

`client.openai` refreshes your access token on every request. `client.anthropic`
keeps the token it was created with, so read the property again in programs that
run longer than a token lasts (48 hours).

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

**Stream long responses.** Set `"stream": true` on federated requests. Tokens
arrive as they are generated, so a long answer does not sit on a silent
connection until a client or proxy times out.

**Sessions.** Send `X-ALCF-Session-ID` with the same value on related requests,
such as the turns of one agent session. On models configured for it, the
gateway then prefers to send them to the same backend, which can reuse its
prompt cache. The headers that Claude Code (`X-Claude-Code-Session-Id`), Codex
(`session-id`, `thread-id`), OpenCode (`x-session-affinity`,
`x-opencode-session`), pi (`x-session-id`), and Open WebUI
(`X-OpenWebUI-Chat-Id`) send work too.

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

The official OpenAI and Anthropic SDKs follow short `Retry-After` delays on their
own, but give up on a cold start, so run `alcf-ai models warmup` first. Model
servers' own 4xx errors (for example, a prompt longer than the context window)
are returned unchanged.

**Legacy v1 routes.** For clients written against FIRST v1, the gateway still
serves the old `/resource_server/{cluster}/{framework}/v1/...` routes. They are
deprecated; move to the `/api` routes above. The
[v1 appendix](https://github.com/argonne-lcf/FIRST/blob/main/docs/appendix-v1-migration.md)
maps each old route to its replacement.

## Data staging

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
uvx alcf-tokens login inference --authorize-transfer $STAGING:https

# Plus your own Globus collection (repeat --authorize-transfer for more):
uvx alcf-tokens login inference --authorize-transfer $STAGING:https \
                                --authorize-transfer $MY_COLLECTION
```

Append `:data_access` to collections that require it, which includes most
institutional collections (`$MY_COLLECTION:data_access`). Globus Connect
Personal does not need it. The ALCF aliases `home`, `eagle` and `flare` already
include it, so `--authorize-transfer home` authorizes your ALCF home directory.
See the
[alcf-tokens README](https://github.com/argonne-lcf/alcf-tokens#authorizing-collections)
for details.

Globus maps these transfers to your ALCF account, so an active ALCF account must
be linked to your Globus identity. Globus asks you to link one, or to sign in
again, when you approve the login.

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

## Segment images with SAM3

Segment a single image by text prompt with [Meta SAM3](https://github.com/facebookresearch/sam3).
The image is uploaded for you, and the result comes back in the response.
Task models only read from your staging area, so download a remote image
first:

```bash
curl -sLO https://raw.githubusercontent.com/masalim2/sam3-service/refs/heads/main/examples/images/groceries.jpg
uvx alcf-ai sam3 submit-image groceries.jpg "Baguette" \
  -o result.json --save-labelmap labels.npy

# Render masks + boxes to a PNG. uv fetches the script and its dependencies:
uv run https://raw.githubusercontent.com/argonne-lcf/FIRST/main/scripts/sam3_preview.py \
  image groceries.jpg result.json labels.npy preview.png
```

To segment an image that is already in your staging area, give its full path on
the cluster: the path from `alcf-ai staging info`, followed by the image's path
in your staging area. `submit-image` has no Globus options, so bring in an image
from a collection with `staging upload` first.

For high throughput, bundle images and prompts into WebDataset shards with
[`sam3_create_webdataset.py`](https://github.com/argonne-lcf/FIRST/blob/main/scripts/sam3_create_webdataset.py),
then submit each shard. Each results tar comes back next to its shard
(`shard-00000.results.tar`). Use a new, empty `--output-dir`: the script does not
remove shards or results from an earlier run.

```bash
uv run https://raw.githubusercontent.com/argonne-lcf/FIRST/main/scripts/sam3_create_webdataset.py \
    /path/to/tiff-stack .tiff \
    "Phloem Fibers" "Hydrated Xylem vessels" "Air-based Pith cells" \
    --output-dir test-wds --shard-size 100 --num-workers 4

# These are SYNAPS-I images, so use the SYNAPS-I fine-tune (see below).
# Each shard occupies one GPU. -P 16 keeps 16 in flight, the per-user limit for SAM3.
# Add --from-collection-id $MY_COLLECTION to move the shards with Globus instead.
printf '%s\n' test-wds/shard-?????.tar | xargs -P 16 -I{} \
  uvx alcf-ai sam3 submit-batch {} --model sam3-synaps-i >> batch-inference.log 2>&1

uv run https://raw.githubusercontent.com/argonne-lcf/FIRST/main/scripts/sam3_preview.py \
  batch test-wds/shard-00000.tar test-wds/shard-00000.results.tar
```

### Fine-tuned SAM3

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

## Segment images with DINOv3

[DINOv3](https://github.com/facebookresearch/dinov3) segments a **whole folder
of images at once**. The folder is staged in, the GPU dataloader batches over
every image in it, and the results folder (semantic masks, plus optional
overlays) comes back next to the input folder:

```bash
uvx alcf-ai dinov3 submit /path/to/image-folder --save-overlay  # --output-dir DIR to choose where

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

## Staging and task models in Python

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

# SAM3 on a WebDataset shard (the call returns when the shard is done):
stagein = staging.stage_in(Path("shard-00000.tar"), Path("shard-00000.tar"))
batch = client.sam3.submit_batch(staging.remote_path(stagein))
staging.stage_out(Path(Path(batch.result_path).name), Path("shard-00000.results.tar"))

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

## Using an alternate service URL

The client defaults to <https://inference-api.alcf.anl.gov/api>.  The URL includes the
`/api` prefix.  Override it with:

1. the `inference_base_url` environment variable (also read from `.env`),
2. `alcf-ai --base-url http://localhost:8000/api ...` on the command line, or
3. `InferenceClient(base_url="...")` in Python.
