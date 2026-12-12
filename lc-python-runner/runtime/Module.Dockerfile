# Use a separate context containing only approved module sources under modules/.
# Publish a different immutable image per dependency environment.
FROM lc-worker:base
COPY modules/ /opt/lc/modules/
