import json
import subprocess
import time
import unittest

from test_sandbox import CLIENT, request, Sandbox as BaseSandbox


def resources(kind):
    data = subprocess.check_output(["kubectl", "-n", "lc-workers", "get", kind, "-o", "json"])
    return json.loads(data)["items"]


class JobTest(unittest.TestCase):
    stop = BaseSandbox.stop
    hanging = BaseSandbox.hanging
    probe = BaseSandbox.probe

    def tearDown(self):
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline and (resources("jobs") or resources("pods")):
            time.sleep(.5)
        self.assertFalse(resources("jobs"))
        self.assertFalse(resources("pods"))

    def test_offline_and_unprivileged(self):
        self.probe("pod")

    def test_memory_limit_and_recovery(self):
        result = self.probe("oom", False)
        self.assertIn(b"before memory pressure", result.stderr)
        self.assertTrue(result.returncode == 137 or b"MemoryError" in result.stderr or
                        b"container not found" in result.stderr or b"terminated" in result.stderr,
                        (result.returncode, result.stderr))
        self.probe("pod")

    def test_one_saturated_tenant_does_not_block_another(self):
        limited = CLIENT[:2] + ["tenant-2"]
        p = self.hanging(limited)
        try:
            denied = subprocess.run(limited, input=request("pod"), capture_output=True, timeout=10)
            self.assertEqual(125, denied.returncode)
            self.assertIn(b"tenant worker quota reached", denied.stderr)
            self.probe("pod")  # tenant-1 still has its own capacity
            self.assertIsNone(p.poll())
        finally:
            self.stop(p)

    def test_pod_cgroup(self):
        p = self.hanging(CLIENT)
        try:
            pod, = resources("pods")
            uid = pod["metadata"]["uid"]

            def node(*command):
                return subprocess.check_output(["docker", "exec", "lc-control-plane", *command],
                                               text=True).strip()

            path, = node("find", "/sys/fs/cgroup", "-type", "d", "-name",
                         "*pod" + uid.replace("-", "_") + ".slice").splitlines()
            limits = {file: node("cat", path + "/" + file)
                      for file in ["cpu.max", "memory.max", "pids.max"]}
            print("Worker pod cgroup", limits, flush=True)
            quota, period = map(int, limits["cpu.max"].split())
            self.assertEqual(0.5, quota / period)
            self.assertEqual(str(384 << 20), limits["memory.max"])
            self.assertEqual("128", limits["pids.max"])
            self.assertEqual(1, len(node("cat", "/proc/swaps").splitlines()))
        finally:
            self.stop(p)

    def test_process_failure(self):
        result = self.probe("crash", False)
        self.assertIn(b"stdout before signal", result.stderr)

    def test_jvm_death(self):
        p = self.hanging(["java", "tests/Parent.java", *CLIENT])
        try:
            job, = resources("jobs")
            pod, = resources("pods")
            self.assertEqual(330, job["spec"]["activeDeadlineSeconds"])
            self.assertEqual(30, job["spec"]["ttlSecondsAfterFinished"])
            self.assertEqual("lc-gvisor", pod["spec"]["runtimeClassName"])
            self.assertFalse(pod["spec"]["automountServiceAccountToken"])
        finally:
            p.kill()
            p.wait(5)


if __name__ == "__main__":
    unittest.main(defaultTest="JobTest", verbosity=2)
