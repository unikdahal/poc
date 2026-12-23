# syntax=docker/dockerfile:1.7
#
# Ember image: the web UI is built first, then embedded into the server
# binary at compile time; the result runs as a non-root user on distroless.
#
#   docker build -t ember:dev .
#   docker build --build-arg CARGO_FEATURES=hdfs -t ember:dev-hdfs .
#
# Runtime contract (see docs/kubernetes.md):
#   port 18080; /healthz (liveness), /readyz (ready after the first scan)
#   /data  writable: catalog, snapshots, statement index, warehouse
#   /tmp   writable: SQL console spill
#   SIGTERM: stops accepting connections and finishes in-flight requests

FROM node:22-bookworm-slim AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/ ./
RUN npm run build

FROM rust:1.97-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY --from=ui /src/ui/dist ./ui/dist
ARG CARGO_FEATURES=""
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --profile dist --locked -p ember-cli ${CARGO_FEATURES:+--features "$CARGO_FEATURES"} \
 && install -D target/dist/ember /out/ember \
 && mkdir -p /out/data

FROM gcr.io/distroless/cc-debian12:nonroot
LABEL org.opencontainers.image.title="ember" \
      org.opencontainers.image.description="A Spark History Server in Rust: Spark-compatible UI and REST API, diagnostics, statement search, SQL over all runs" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.source="https://github.com/unikdahal/poc"
COPY --from=build /out/ember /usr/local/bin/ember
# writable by the image's user, so `docker run` works without a volume
# (on Kubernetes a PersistentVolume is mounted here)
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
WORKDIR /data
ENV EMBER_DATA_DIR=/data \
    RUST_LOG=info \
    MALLOC_ARENA_MAX=2
EXPOSE 18080
ENTRYPOINT ["/usr/local/bin/ember"]
CMD ["serve"]
