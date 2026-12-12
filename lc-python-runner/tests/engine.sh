#!/bin/sh
set -eu
test "$(id -u)" = 185
test ! -e /var/run/secrets/kubernetes.io/serviceaccount/token
test ! -e /etc/lc/tenants.json
test -S /run/lc/runner.sock
exec /opt/java/openjdk/bin/java -Xmx1250m -XX:ActiveProcessorCount=2 -Duser.home=/work \
  --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-exports=java.base/sun.security.action=ALL-UNNAMED \
  -cp '/opt/test/classes:/opt/test/test-classes:/opt/test/*' org.junit.runner.JUnitCore org.apache.spark.sql.lc.KyuubiTest
