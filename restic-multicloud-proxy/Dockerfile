# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.94
ARG RESTIC_VERSION=0.19.1

# Binaire statique restic officiel (evite la version obsolete des depots Debian)
FROM restic/restic:${RESTIC_VERSION} AS restic-bin

# Socle toolchain commun : partage entre le conteneur de tests et le build applicatif
FROM rust:${RUST_VERSION}-bookworm AS rust-base
WORKDIR /app

# Stage de test (isole du build de production pour ne pas polluer ni invalider son cache)
FROM rust-base AS tester
COPY --from=restic-bin /usr/bin/restic /usr/local/bin/restic
RUN rustup component add clippy \
    && apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && restic version
CMD ["./scripts/test_v0.sh"]

# Chaine de build applicatif (cargo-chef + binaire release)
FROM rust-base AS chef
RUN cargo install cargo-chef --locked

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
RUN cargo build --release --locked --bin restic-proxy

# Image de production minimaliste (zero shell, zero restic, zero toolchain Rust)
FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
WORKDIR /app
COPY --from=builder /app/target/release/restic-proxy /usr/local/bin/restic-proxy
USER 1000:1000
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/restic-proxy"]
