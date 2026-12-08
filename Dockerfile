# syntax=docker/dockerfile:1.7
# franzoxide worker image: the `franzoxide` binary (built-in FileStream, S3,
# Iceberg and BigQuery connectors), the `franzoxide-nats` gRPC plugin
# (NATS JetStream connectors) and `franzoxide-storage-sink` for out of process
# use.

FROM rust:1-bookworm AS build
COPY docker/with-ca.sh /usr/local/bin/with-ca
RUN --mount=type=secret,id=ca,mode=0444 \
    with-ca sh -c 'apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*'
WORKDIR /src
COPY . .
# Use the image's toolchain rather than downloading the pinned components.
RUN rm -f rust-toolchain.toml
RUN --mount=type=secret,id=ca,mode=0444 \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    with-ca cargo build --release --locked -p franzoxide-runtime -p franzoxide-storage-sink -p franzoxide-nats-connectors \
    && mkdir -p /out \
    && cp target/release/franzoxide target/release/franzoxide-storage-sink target/release/franzoxide-nats /out/

FROM debian:bookworm-slim
COPY docker/with-ca.sh /usr/local/bin/with-ca
RUN --mount=type=secret,id=ca,mode=0444 \
    with-ca sh -c 'apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 curl && rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/99ca' \
    && useradd --system --uid 1000 --home-dir /var/lib/franzoxide --create-home franzoxide
COPY --from=build /out/ /usr/local/bin/
COPY docker/worker.properties /etc/franzoxide/worker.properties
USER franzoxide
WORKDIR /var/lib/franzoxide
EXPOSE 8083
# Settings come from worker.properties, overridden by CONNECT_* variables
# (CONNECT_BOOTSTRAP_SERVERS, CONNECT_GROUP_ID...), like the Confluent images.
ENTRYPOINT ["franzoxide"]
CMD ["distributed", "/etc/franzoxide/worker.properties"]
