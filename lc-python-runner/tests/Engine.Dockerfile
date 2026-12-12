# The engine fixture exercises the unmodified executor pod template with native sidecar.
FROM eclipse-temurin:17-jre-jammy AS jre
FROM python:3.12-slim-bookworm
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --chmod=755 launch.py /opt/lc/launch.py
# Hadoop's UnixLoginModule needs a passwd record for the executor's numeric UID.
RUN ln -sf /usr/local/bin/python3 /usr/bin/python3 \
 && groupadd --system --gid 185 spark \
 && useradd --system --uid 185 --gid 185 --home-dir /work --create-home --shell /usr/sbin/nologin spark
COPY --chown=185:185 classpath/ /opt/test/
COPY --chown=185:185 classes/ /opt/test/classes/
COPY --chown=185:185 test-classes/ /opt/test/test-classes/
ENV HOME=/work SPARK_LOCAL_IP=127.0.0.1
WORKDIR /work
USER 185:185
RUN test "$(id -un)" = spark && test -r /opt/test/engine-path && test -r /opt/test/test-classes/org/apache/spark/sql/lc/KyuubiTest.class
COPY --chmod=755 engine.sh /opt/test/engine.sh
ENTRYPOINT ["/opt/test/engine.sh"]
