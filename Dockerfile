# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /src/target/release/cb-model-proxy /src/target/release/cb-node-sampler /src/target/release/cb-retention /src/target/release/cb-anomaly-bundle /usr/local/bin/
RUN mkdir -p /data && chown 10001:10001 /data
USER 10001:10001
VOLUME ["/data"]
EXPOSE 8000
ENTRYPOINT ["cb-model-proxy"]
CMD ["--listen", "0.0.0.0", "--port", "8000", "--data-dir", "/data"]
