"""Kubernetes backend. Only the broker has API credentials. No guest data in pod logs."""
import contextlib
import json
import os
from pathlib import Path
import re
import select
import subprocess
import time
import uuid


def job(name, image, namespace):
    # The long-lived entrypoint does not import modules. The single worker starts via
    # non-TTY exec after admission, so binary results are never a container log stream.
    tags = {"app.kubernetes.io/name": "lc-worker", "lc-run": name}
    container = {
        "name": "guest", "image": image, "imagePullPolicy": "IfNotPresent",
        "command": ["/usr/local/bin/python", "-I", "-S", "-B", "-c",
                    "import time; time.sleep(360)"],
        "securityContext": {
            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
        },
        "resources": {key: {"cpu": "500m", "memory": "384Mi", "ephemeral-storage": "64Mi"}
                      for key in ("requests", "limits")},
        "volumeMounts": [{"name": "tmp", "mountPath": "/tmp"}],
    }
    spec = {
        "runtimeClassName": "lc-gvisor", "restartPolicy": "Never",
        "serviceAccountName": "lc-guest", "automountServiceAccountToken": False,
        "enableServiceLinks": False, "terminationGracePeriodSeconds": 1,
        "dnsPolicy": "None", "dnsConfig": {"nameservers": ["127.0.0.1"]},
        "securityContext": {"runAsNonRoot": True, "runAsUser": 65532, "runAsGroup": 65532,
                            "seccompProfile": {"type": "RuntimeDefault"}},
        "containers": [container],
        "volumes": [{"name": "tmp", "emptyDir": {"medium": "Memory", "sizeLimit": "32Mi"}}],
    }
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": namespace, "labels": tags},
        "spec": {"activeDeadlineSeconds": 330, "ttlSecondsAfterFinished": 30,
                 "backoffLimit": 0, "parallelism": 1, "completions": 1,
                 "template": {"metadata": {"labels": tags}, "spec": spec}},
    }


class Kubernetes:
    def __init__(self, path, images):
        config = json.loads(Path(path).read_text())
        self.namespace = config["namespace"]
        if not re.fullmatch(r"lc-workers(-[a-z0-9]+)*", self.namespace):
            raise ValueError("use a dedicated lc-workers namespace")
        self.refs = config["images"]
        if set(self.refs) != images:
            raise ValueError("Kubernetes image map must exactly cover admitted digests")
        for digest, ref in self.refs.items():
            if not re.fullmatch(r"[a-z0-9][a-z0-9.:-]*/[a-z0-9._/-]+@" + re.escape(digest), ref):
                raise ValueError("each worker image must be pinned to its registered manifest digest")
        self.cli = ["kubectl", "--namespace", self.namespace]
        # Verify permissions and the presence of the deny policy before opening the socket.
        policy = self.api("get", "networkpolicy", "lc-deny", "-o", "json")["spec"]
        if (policy["podSelector"] or set(policy["policyTypes"]) != {"Ingress", "Egress"}
                or policy.get("ingress") or policy.get("egress")):
            raise ValueError("worker namespace requires a default-deny policy")

    def api(self, *args, body=None):
        result = subprocess.run([*self.cli, "--request-timeout=8s", *args],
                                input=json.dumps(body).encode() if body else b"",
                                check=True, capture_output=True, timeout=12)
        return json.loads(result.stdout) if result.stdout and args[0] != "delete" else None

    def ready(self, name, uid, control, deadline):
        while time.monotonic() < deadline:
            if select.select([control], [], [], .25)[0]:
                return None
            items = self.api("get", "pods", "-l", "lc-run=" + name, "-o", "json")["items"]
            for pod in items:
                if not any(o["uid"] == uid and o.get("controller")
                           for o in pod["metadata"]["ownerReferences"]):
                    raise RuntimeError("unexpected worker owner")
                state = pod["status"]
                if state["phase"] in ("Failed", "Succeeded"):
                    raise RuntimeError("guest terminated before attach")
                for status in state.get("containerStatuses", []):
                    if status.get("state", {}).get("waiting", {}).get("reason") in (
                            "ErrImagePull", "ImagePullBackOff", "CreateContainerConfigError"):
                        raise RuntimeError("worker image unavailable or configuration rejected")
                if any(c["type"] == "Ready" and c["status"] == "True"
                       for c in state.get("conditions", [])):
                    return pod
        raise TimeoutError("worker did not become ready")

    def execute(self, control, image, files, deadline):
        name = "lc-" + uuid.uuid4().hex
        ref = self.refs[image]
        desired = job(name, ref, self.namespace)
        try:
            created = self.api("create", "-f", "-", "-o", "json", body=desired)
            pod = self.ready(name, created["metadata"]["uid"], control, min(deadline, time.monotonic() + 60))
            if pod is None:
                return 125
            spec = pod["spec"]
            guest, = spec["containers"]
            if (spec["runtimeClassName"] != "lc-gvisor" or guest["image"] != ref
                    or spec.get("initContainers") or spec.get("hostNetwork")
                    or spec.get("automountServiceAccountToken", True)
                    or spec.get("serviceAccountName") != "lc-guest"
                    or guest["securityContext"].get("readOnlyRootFilesystem") is not True
                    or [m["name"] for m in guest.get("volumeMounts", [])] != ["tmp"]):
                raise RuntimeError("worker pod changed after admission")
            command = [*self.cli, "exec", "-i", pod["metadata"]["name"], "-c", "guest", "--",
                       "/usr/local/bin/python", "-I", "-B", "-u", "/opt/lc/worker.py"]
            with subprocess.Popen(command, stdin=files[0], stdout=files[1], stderr=files[2]) as process:
                try:
                    with contextlib.ExitStack() as stack:
                        fd = os.pidfd_open(process.pid)
                        stack.callback(os.close, fd)
                        ready, _, _ = select.select([control, fd], [], [], max(0, deadline - time.monotonic()))
                        if fd not in ready:
                            return 125 if control in ready else 124
                        return process.wait()
                finally:
                    if process.poll() is None:
                        process.kill()
        finally:
            # Foreground propagation stops dependants. The Job deadline and TTL also
            # cover broker SIGKILL and a lost API response after creation.
            self.api("delete", "job", name, "--ignore-not-found", "--cascade=foreground",
                     "--wait=false")
