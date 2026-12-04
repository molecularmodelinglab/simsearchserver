# syntax=docker/dockerfile:1
#
# One image for the whole service: the Rust index server (and builder), the
# web build, and the Python query service that ties them together.

## Rust: index server and builder
FROM rust:1-bookworm AS rust

# The CPU the binaries are tuned for
ARG TARGET_CPU=x86-64-v3

WORKDIR /src
COPY rust_server/ ./

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    RUSTFLAGS="-C target-cpu=${TARGET_CPU}" \
        cargo build --release --locked -p server -p builder \
 && mkdir -p /out \
 && cp target/release/server target/release/builder /out/

## Web: the static frontend
FROM node:22-bookworm-slim AS web

WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci

COPY web/ ./
RUN npm run build

## Runtime
FROM python:3.14-slim

# git: salsa-lit installs from GitHub
# curl: health checks
# tini: a PID 1 that forwards signals, so `docker stop` shuts every 
# process down cleanly.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git curl tini \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY simsearch/ simsearch/
COPY simsearch_api/ simsearch_api/
RUN --mount=type=cache,target=/root/.cache/pip pip install .

COPY --from=rust /out/server /out/builder /usr/local/bin/
COPY --from=web /web/dist /app/web/dist
COPY docker/entrypoint.sh /usr/local/bin/smallsa-entrypoint

# The container bindings
ENV SIMSEARCH_API_CONFIG=/config/service.yaml \
    INDEX_ROOT=/indexes \
    HF_HOME=/hf-cache \
    HOME=/tmp \
    PYTHONUNBUFFERED=1

EXPOSE 8000

ENTRYPOINT ["tini", "-g", "--", "smallsa-entrypoint"]
