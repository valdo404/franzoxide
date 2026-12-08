# syntax=docker/dockerfile:1.7
# franzoxide worker images:
#
# * default target: the `franzoxide` binary (built-in connectors), the
#   `franzoxide-nats` gRPC plugin (NATS JetStream connectors) and
#   `franzoxide-storage-sink` for out of process use;
# * `jvm` target (`docker build --target jvm`): the same on a JRE, with
#   `franzoxide-jvm` to run Kafka Connect connector JARs from `plugin.path`.

# The Java bridge of franzoxide-jvm and the Kafka Connect API jars.
FROM maven:3.9-eclipse-temurin-21 AS bridge
COPY docker/with-ca.sh /usr/local/bin/with-ca
WORKDIR /java
COPY crates/franzoxide-jvm-host/java/pom.xml ./
COPY crates/franzoxide-jvm-host/java/src ./src
RUN --mount=type=secret,id=ca,mode=0444 \
    --mount=type=cache,target=/root/.m2 \
    with-ca mvn -B -q package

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
    with-ca cargo build --release --locked -p franzoxide-runtime -p franzoxide-storage-sink -p franzoxide-nats-connectors -p franzoxide-jvm-host \
    && mkdir -p /out /out-jvm \
    && cp target/release/franzoxide target/release/franzoxide-storage-sink target/release/franzoxide-nats /out/ \
    && cp target/release/franzoxide-jvm /out-jvm/

# Kafka Connect connector JARs: put them in a directory of plugin.path
# (/usr/share/java or /usr/share/confluent-hub-components, as in the
# Confluent images), one directory per plugin.
FROM eclipse-temurin:21-jre AS jvm
COPY docker/with-ca.sh /usr/local/bin/with-ca
RUN --mount=type=secret,id=ca,mode=0444 \
    with-ca sh -c 'apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/99ca' \
    && (userdel -r ubuntu 2>/dev/null || true) \
    && useradd --system --uid 1000 --home-dir /var/lib/franzoxide --create-home franzoxide \
    && install -d -o franzoxide /var/lib/franzoxide/files \
    && mkdir -p /usr/share/java /usr/share/confluent-hub-components
COPY --from=build /out/ /usr/local/bin/
COPY --from=build /out-jvm/ /usr/local/bin/
COPY --from=bridge /java/target/jvm-home/ /usr/local/share/franzoxide/jvm/
COPY docker/worker.properties /etc/franzoxide/worker.properties
ENV CONNECT_PLUGIN_PATH=/usr/share/java,/usr/share/confluent-hub-components
USER franzoxide
WORKDIR /var/lib/franzoxide
EXPOSE 8083
ENTRYPOINT ["franzoxide"]
CMD ["distributed", "/etc/franzoxide/worker.properties"]

FROM debian:bookworm-slim AS franzoxide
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
