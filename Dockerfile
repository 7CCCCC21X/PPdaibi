# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Cache dependency compilation layer
COPY Cargo.toml Cargo.lock* ./
RUN mkdir -p src migrations/postgres migrations/sqlite \
    && echo "fn main() {}" > src/main.rs \
    && echo "" > src/lib.rs \
    && (cargo build --release --locked || cargo build --release) \
    && rm -rf src target/release/bsc-token-monitor target/release/deps/bsc_token_monitor* target/release/deps/libbsc_token_monitor* target/release/.fingerprint/bsc-token-monitor*

# Build real application binary
COPY migrations ./migrations
COPY web ./web
COPY src ./src
RUN touch src/main.rs src/lib.rs && cargo build --release --bin bsc-token-monitor

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    tzdata \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --system --gid 10001 monitor \
    && useradd --system --uid 10001 --gid 10001 --create-home monitor \
    && mkdir -p /data /app \
    && chown -R monitor:monitor /data /app

ENV TZ=Asia/Shanghai
ENV PORT=8080
ENV RUST_LOG=bsc_token_monitor=info,warn
ENV LOG_FORMAT=json

WORKDIR /app
COPY --from=builder /app/target/release/bsc-token-monitor /usr/local/bin/bsc-token-monitor
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=45s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PORT:-8080}/health" || exit 1

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
