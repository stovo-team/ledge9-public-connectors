FROM rust:1.89-trixie AS builder
WORKDIR /workspace
COPY ledge9-connector-sdk/ ledge9-connector-sdk/
COPY ledge9-public-connectors/ ledge9-public-connectors/
WORKDIR /workspace/ledge9-public-connectors
RUN cargo build --release --locked

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates wget \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data && chmod 700 /data
COPY --from=builder /workspace/ledge9-public-connectors/target/release/ledge9-public-connectors /usr/local/bin/ledge9-connector-host
ENV CONNECTOR_HOST=0.0.0.0 CONNECTOR_PORT=8080 CONNECTOR_STATE_FILE=/data/gmail-connections.json
EXPOSE 8080
CMD ["ledge9-connector-host"]
