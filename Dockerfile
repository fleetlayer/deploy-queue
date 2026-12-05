FROM rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS build
WORKDIR /src
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY src ./src
COPY examples ./examples
RUN cargo build --release --locked

# Pinned by digest (Dependabot proposes new ones); the upgrade takes Debian's security fixes released since that image,
# which scripts/scan-image would otherwise fail on.
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 1000 --create-home app && mkdir /data /config && chown app:app /data
COPY --from=build /src/target/release/deploy-queue /usr/local/bin/deploy-queue
USER 1000:1000
# The settings file is mounted here; its server.database should be under /data
ENV DEPLOY_QUEUE_CONFIG=/config/deploy-queue.yaml
EXPOSE 8080
CMD ["deploy-queue", "serve"]
