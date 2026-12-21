# syntax=docker/dockerfile:1

FROM rust:1.100-slim-trixie AS builder
WORKDIR /src

# Build-time git SHA fallback when .git is excluded from Docker context.
ARG RGRAPH_GIT_SHA=unknown
ENV RGRAPH_GIT_SHA=${RGRAPH_GIT_SHA}

COPY Cargo.toml Cargo.lock README.md LICENSE ./
COPY crates ./crates

ARG TARGETARCH
RUN --mount=type=cache,id=cargo-registry-${TARGETARCH},target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git-${TARGETARCH},target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cargo-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo build --locked --release -p rgraph-cli -p rgraph-service --features rgraph-cli/parquet \
    && install -D target/release/rgraph /out/rgraph \
    && install -D target/release/rgraphd /out/rgraphd \
    && install -D target/release/rgraph-mcp /out/rgraph-mcp

FROM debian:trixie-slim AS runtime

ARG RGRAPH_GIT_SHA=unknown
LABEL org.opencontainers.image.title="rgraph" \
      org.opencontainers.image.description="Zero-bloat memory-mapped CSR graph engine, HTTP service (rgraphd), Web Explorer, and MCP server" \
      org.opencontainers.image.source="https://github.com/unbatch/rgraph" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.revision="${RGRAPH_GIT_SHA}"

# System root CAs, CLI utilities, and jemalloc (returns dirty pages to the OS without glibc
# arena fragmentation across snapshot hot-reloads and delta-overlay churn).
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl gzip libjemalloc2 \
    && ln -s /usr/lib/*/libjemalloc.so.2 /usr/local/lib/libjemalloc.so \
    && test -f /usr/local/lib/libjemalloc.so \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /var/lib/rgraph rgraph

WORKDIR /var/lib/rgraph
COPY --from=builder /out/rgraph /usr/local/bin/rgraph
COPY --from=builder /out/rgraphd /usr/local/bin/rgraphd
COPY --from=builder /out/rgraph-mcp /usr/local/bin/rgraph-mcp
COPY LICENSE /usr/share/doc/rgraph/LICENSE
COPY scripts/fetch-dataset.sh /usr/local/bin/rgraph-fetch-dataset
COPY scripts/docker-entrypoint.sh /usr/local/bin/rgraph-entrypoint.sh
COPY examples/rgraphd.toml /usr/share/rgraph/rgraphd.toml.example
COPY examples/schema.toml /etc/rgraph/schema.toml

RUN sed -i 's/\r$//' /usr/local/bin/rgraph-fetch-dataset /usr/local/bin/rgraph-entrypoint.sh \
    && chmod 0755 /usr/local/bin/rgraph-fetch-dataset /usr/local/bin/rgraph-entrypoint.sh \
    && mkdir -p /var/lib/rgraph/data/jobs \
    && chown -R rgraph:rgraph /var/lib/rgraph

ENV LD_PRELOAD=/usr/local/lib/libjemalloc.so \
    MALLOC_CONF=dirty_decay_ms:5000,muzzy_decay_ms:10000

USER rgraph
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=60s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/rgraph-entrypoint.sh"]
CMD ["--help"]
