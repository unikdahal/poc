"""Use real server-side admission without launching any mutated pod."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "runtime"))
from kube import job


def check(resource, expected=None):
    result = subprocess.run(["kubectl", "create", "--dry-run=server", "-f", "-"],
                            input=json.dumps(resource), text=True, capture_output=True)
    if expected is None:
        if result.returncode:
            raise RuntimeError(result.stderr)
    elif result.returncode == 0 or expected not in result.stderr:
        raise RuntimeError(f"expected admission denial {expected}, received {result.stderr!r}")


ref = "docker.io/library/lc-worker@" + os.environ["LC_TEST_IMAGE"]
worker = job("lc-check", ref, "lc-workers")
pod = {"apiVersion": "v1", "kind": "Pod", "metadata": worker["metadata"],
       "spec": worker["spec"]["template"]["spec"]}
check(worker)
check(pod)
# Admission policies propagate asynchronously. Wait for a specific denial from each.
for original, key, value, reason in [
        (worker, "activeDeadlineSeconds", 3600, "lc-worker-deadline"),
        (pod, "runtimeClassName", None, "lc-worker-boundary")]:
    invalid = copy.deepcopy(original)
    invalid["spec"][key] = value
    for attempt in range(30):
        try:
            check(invalid, reason)
            break
        except RuntimeError:
            if attempt == 29:
                raise
            time.sleep(.5)
for mutate in [
        lambda p: p.update(automountServiceAccountToken=True),
        lambda p: p["containers"][0].update(image="docker.io/library/lc-worker:latest"),
        lambda p: p["containers"][0]["resources"]["limits"].update(memory="1Gi"),
        lambda p: p["volumes"][0].update(emptyDir={"medium": "Memory", "sizeLimit": "2Gi"}),
        lambda p: p["containers"][0].update(env=[{"name": "EXTRA", "value": "injected"}])]:
    invalid = copy.deepcopy(pod)
    mutate(invalid["spec"])
    check(invalid, "lc-worker-boundary")
print("Admission verified: 2 approved templates and 7 denied changes")
