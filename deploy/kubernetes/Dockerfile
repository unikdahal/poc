# Build with the extracted, verified batch-ha release as the build context.
# No dependency downloads or Spark distribution overlays.
FROM docker.io/library/eclipse-temurin:17-jre-resolute@sha256:56f93f071f9d14ff2994654fffae14db6d0d875f6cf13f50ec4ebf4e73ba6738
RUN groupadd --gid 185 spark && useradd --uid 185 --gid 185 --home-dir /tmp --no-create-home spark
WORKDIR /opt/batch-ha
COPY bin/ bin/
COPY lib/ lib/
COPY executor/ executor/
COPY deploy/kubernetes/entrypoint deploy/kubernetes/executor.yaml deploy/kubernetes/
COPY SHA256SUMS .
RUN test -e lib/spark-kubernetes_2.12-3.5.8.jar && \
    test -x bin/ha && test -x deploy/kubernetes/entrypoint && \
    for jar in executor/*.jar; do test -f "$jar" || exit 1; done
ENV HOME=/tmp
USER 185:185
WORKDIR /tmp
# Verify release checksums and load the bundled JNI library as the runtime user.
RUN /opt/batch-ha/bin/ha check-native
ENTRYPOINT ["/opt/batch-ha/deploy/kubernetes/entrypoint"]
