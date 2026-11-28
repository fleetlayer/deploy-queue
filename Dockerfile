FROM rust:1.99.1-bookworm AS build
WORKDIR /src
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY src ./src
COPY examples ./examples
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 1000 --create-home app && mkdir /data /config && chown app:app /data
COPY --from=build /src/target/release/deploy-queue /usr/local/bin/deploy-queue
USER 1000:1000
# The settings file is mounted here; its server.database should be under /data
ENV DEPLOY_QUEUE_CONFIG=/config/deploy-queue.yaml
EXPOSE 8080
CMD ["deploy-queue", "serve"]
