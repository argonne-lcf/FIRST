# The gateway image (inference-gateway and controller-manager). Two stages: the
# build stage resolves the virtualenv with uv; the runtime stage gets only the
# venv and the code, with no uv, no compiler and no package-manager cache.
#
# The base is pinned by digest, so its Debian packages change only when the pin
# does. The runtime stage applies Debian's security updates on top, but Docker
# caches that layer: rebuild without the cache on a schedule, and refresh the
# pins (docs/deployment/docker.md, "Keeping images patched").

# --- Build --------------------------------------------------------------------
FROM python:3.12.16-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.15@sha256:9e1afff0fa28872489c48436636abdb8b81f1a7cb4ad2052e73cb28b834f0027 /uv /bin/

ENV UV_NO_DEV=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

COPY uv.lock pyproject.toml ./
COPY packages/common/pyproject.toml  packages/common/
COPY packages/gateway/pyproject.toml packages/gateway/

# Third-party dependencies, from wheels only: --no-build fails the build if one
# would need compiling, so the image never needs a compiler or headers.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --package first-gateway --frozen --no-install-workspace --no-dev --no-build

# The workspace (all members: uv needs every one present to resolve the lock).
COPY packages packages
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --package first-gateway --frozen --no-dev
RUN chmod -R a+rX packages/common packages/gateway

# --- Runtime ------------------------------------------------------------------
FROM python:3.12.16-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Debian security updates newer than the pinned base. Cached by Docker until
# a no-cache rebuild or a new base pin.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get -y upgrade \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Match the host service account that owns the secrets under pki/:
# Compose bind-mounts file secrets with their host uid and mode unchanged.
ARG APP_UID=900
RUN useradd -m -u ${APP_UID} app \
    # Large inference bodies spill here (Settings.prompt_storage_dir). Compose
    # mounts a named volume over it; an empty volume is seeded with this
    # directory's ownership.
    && mkdir -p /app/prompt-records \
    && chown app:app /app/prompt-records \
    # No setuid/setgid programs (su, passwd, mount, ...): nothing in the
    # container can gain privileges through one.
    && find / -xdev -type f -perm /6000 -exec chmod a-s {} + \
    # The base image's pip: the app runs from the uv-built venv, which has none.
    && rm -rf /usr/local/bin/pip /usr/local/bin/pip3 /usr/local/bin/pip3.* \
        /usr/local/lib/python3.12/site-packages/pip \
        /usr/local/lib/python3.12/site-packages/pip-*.dist-info

WORKDIR /app
# Root-owned, so the app cannot change its own code. The venv's editable
# installs point at /app/packages/{common,gateway}, as in the build stage;
# alembic.ini and the migrations live in packages/gateway too (make migrate).
COPY --from=build /app/.venv .venv
COPY --from=build /app/packages/common packages/common
COPY --from=build /app/packages/gateway packages/gateway

USER app
EXPOSE 7000

# One uvicorn process per container. Compose runs the replicas and restarts
# them, and nginx balances requests across them (least_conn), so there is no
# gunicorn and no in-container worker pool.

# --timeout-keep-alive stays above nginx's upstream keepalive_timeout (60s).
CMD [".venv/bin/uvicorn", "first_gateway.apiserver.api:app", \
    "--host", "0.0.0.0", "--port", "7000", \
    "--loop", "uvloop", "--http", "httptools", \
    "--timeout-keep-alive", "75", \
    "--timeout-graceful-shutdown", "20", \
    "--no-access-log"]
