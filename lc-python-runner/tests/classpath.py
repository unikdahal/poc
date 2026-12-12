"""Reuse exactly the resolved JARs and order of the successful Spark test JVM."""
import os
from pathlib import Path
import shutil
import sys
import xml.etree.ElementTree as xml

report = xml.parse("target/surefire-reports/TEST-org.apache.spark.sql.lc.RunnerTest.xml")
classpath = report.find(".//property[@name='surefire.test.class.path']").get("value")
bundle = Path(sys.argv[1])
directories = {Path("target", name).resolve(): name for name in ("classes", "test-classes")}
entries = []
for item in classpath.split(os.pathsep):
    if not item:  # Surefire appends a separator after the final JAR.
        continue
    path = Path(item)
    if path in directories:
        entries.append("/opt/test/" + directories[path])
    else:
        if not path.is_file() or path.suffix != ".jar":
            raise ValueError(f"Unexpected test dependency {path}")
        name = f"{len(entries)}-{path.name}"
        shutil.copyfile(path, bundle / "classpath" / name)
        entries.append("/opt/test/" + name)
(bundle / "classpath" / "engine-path").write_text(":".join(entries))
