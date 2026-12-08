# syntax=docker/dockerfile:1

FROM rust:1.100-slim-bookworm AS builder
WORKDIR /src

# Build-time git SHA fallback when .git is excluded from Docker context.
ARG RGRAPH_GIT_SHA=unknown
ENV RGRAPH_GIT_SHA=${RGRAPH_GIT_SHA}

COPY Cargo.toml Cargo.lock README.md LICENSE ./
COPY crates ./crates

RUN cargo build --locked --release -p rgraph-cli -p rgraph-service --features rgraph-cli/parquet

FROM debian:bookworm-slim AS runtime

ARG RGRAPH_GIT_SHA=unknown
LABEL org.opencontainers.image.title="rgraph" \
      org.opencontainers.image.description="Zero-bloat memory-mapped CSR graph engine, HTTP service (rgraphd), Web Explorer, and MCP server" \
      org.opencontainers.image.source="https://github.com/unbatch/rgraph" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.revision="${RGRAPH_GIT_SHA}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl gzip \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /var/lib/rgraph rgraph

WORKDIR /var/lib/rgraph
COPY --from=builder /src/target/release/rgraph /usr/local/bin/rgraph
COPY --from=builder /src/target/release/rgraphd /usr/local/bin/rgraphd
COPY --from=builder /src/target/release/rgraph-mcp /usr/local/bin/rgraph-mcp
COPY LICENSE /usr/share/doc/rgraph/LICENSE
COPY scripts/fetch-dataset.sh /usr/local/bin/rgraph-fetch-dataset
COPY scripts/docker-entrypoint.sh /usr/local/bin/rgraph-entrypoint.sh
COPY examples/rgraphd.toml /usr/share/rgraph/rgraphd.toml.example
COPY examples/schema.toml /etc/rgraph/schema.toml

RUN sed -i 's/\r$//' /usr/local/bin/rgraph-fetch-dataset /usr/local/bin/rgraph-entrypoint.sh \
    && chmod 0755 /usr/local/bin/rgraph-fetch-dataset /usr/local/bin/rgraph-entrypoint.sh \
    && mkdir -p /var/lib/rgraph/data/jobs \
    && chown -R rgraph:rgraph /var/lib/rgraph

USER rgraph
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=60s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/rgraph-entrypoint.sh"]
CMD ["--help"]
