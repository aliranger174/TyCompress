FROM rust:1.97.1-bookworm AS builder
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY migrations ./migrations
COPY src ./src
RUN cargo build --locked --release

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates ffmpeg wget && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /app --create-home --shell /usr/sbin/nologin tycompress \
    && mkdir -p /app/data /app/work && chown -R 10001:10001 /app
WORKDIR /app
COPY --from=builder --chown=10001:10001 /build/target/release/tycompress /usr/local/bin/tycompress
ENV DATABASE_URL=sqlite:///app/data/tycompress.sqlite?mode=rwc \
    WORK_DIR=/app/work \
    LOCK_FILE=/app/data/tycompress.lock \
    HEALTH_ADDR=0.0.0.0:8080 \
    FFMPEG_BIN=ffmpeg \
    FFPROBE_BIN=ffprobe
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/tycompress"]
