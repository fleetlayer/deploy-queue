FROM rust:1.99.1-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS build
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
