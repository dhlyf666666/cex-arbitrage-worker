FROM rust:1-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY config ./config
RUN mkdir -p src && echo "" > src/lib.rs && echo "fn main() {}" > src/main.rs && cargo build --release && rm -rf src
COPY src ./src
RUN touch src/lib.rs src/main.rs && cargo build --release --bin arb-worker

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* && useradd -m -u 10001 arb
WORKDIR /app
COPY --from=builder /app/target/release/arb-worker /usr/local/bin/arb-worker
COPY config ./config
RUN mkdir -p /app/data && chown -R arb:arb /app
USER arb
EXPOSE 9091
ENV ARB_EXECUTION_MODE=paper
ENV ARB_FEED_MODE=hybrid_auto
ENV ARB_DATA_DIR=/app/data
ENV RUST_LOG=info,arb_worker=info,cex_arbitrage_worker=info
ENTRYPOINT ["arb-worker"]
