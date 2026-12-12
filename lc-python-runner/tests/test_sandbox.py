"""Run on a disposable Linux CI host with Docker + runsc, via the real broker."""
import json
import os
from pathlib import Path
import select
import struct
import subprocess
import time
import unittest

IMAGE = os.environ["LC_TEST_IMAGE"]
CLIENT = [os.environ["LC_LAUNCHER"], IMAGE, "tenant-1"]


def request(function):
    spec = {"v": 1, "name": "probes." + function, "summary": True,
            "output": {"fields": [{"name": "x", "type": "long", "nullable": False}]}}
    return json.dumps(spec).encode() + b"\nGE"


def containers():
    return subprocess.check_output(["docker", "ps", "-aq", "--filter", "label=io.lc.managed=runner-v1"],
                                   text=True).split()


class Sandbox(unittest.TestCase):
    def tearDown(self):
        deadline = time.monotonic() + 15
        while containers() and time.monotonic() < deadline:
            time.sleep(.1)
        self.assertEqual([], containers())

    def probe(self, function, success=True):
        p = subprocess.run(CLIENT, input=request(function) + b"Q", capture_output=True, timeout=45)
        if success:
            self.assertEqual(0, p.returncode, p.stderr)
            self.assertEqual(struct.pack("!i", 1) + b"\xff" + struct.pack("<q", 1), p.stdout)
        else:
            self.assertNotEqual(0, p.returncode)
        return p

    def test_isolation_and_fresh_tmp(self):
        self.probe("isolation")
        self.probe("isolation")

    def test_empty_network_allowlist(self):
        self.probe("network")

    def test_service_allowlist(self):
        command = [CLIENT[0], os.environ["LC_OTHER_IMAGE"], "tenant-1"]
        p = subprocess.run(command, input=request("allowed") + b"Q", capture_output=True, timeout=45)
        self.assertEqual(0, p.returncode, p.stderr)
        self.assertEqual(struct.pack("!i", 1) + b"\xff" + struct.pack("<q", 1), p.stdout)
        self.assertFalse(subprocess.check_output(
            ["docker", "network", "ls", "-q", "--filter", "label=io.lc.managed=runner-v1"]))

    def test_unknown_image_rejected(self):
        p = subprocess.run(CLIENT[:1] + ["sha256:" + "0" * 64, "tenant-1"], capture_output=True, timeout=10)
        self.assertNotEqual(0, p.returncode)
        self.assertIn(b"unapproved image", p.stderr)

    def test_tenant_quotas(self):
        restricted = [CLIENT[0], IMAGE, "tenant-2"]
        p = self.hanging(restricted)
        denied = subprocess.run(restricted, input=request("limits"), capture_output=True, timeout=10)
        self.assertIn(b"tenant worker quota reached", denied.stderr)
        self.probe("limits")
        p.kill()
        p.wait(5)
        wrong = [CLIENT[0], os.environ["LC_OTHER_IMAGE"], "tenant-2"]
        denied = subprocess.run(wrong, input=request("limits"), capture_output=True, timeout=10)
        self.assertIn(b"unapproved image", denied.stderr)

    def test_limits(self):
        self.probe("limits")

    def test_signal_logs(self):
        result = self.probe("crash", False)
        self.assertIn(b"stdout before signal", result.stderr)
        self.assertIn(b"stderr before signal", result.stderr)

    def test_oom_contained(self):
        p = self.probe("oom", False)
        print(f"worker exit after memory pressure: {p.returncode}", flush=True)
        self.assertIn(b"before memory pressure", p.stderr)
        self.assertTrue(p.returncode == 137 or b"MemoryError" in p.stderr, p.stderr)
        self.probe("limits")

    def hanging(self, command):
        p = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(self.stop, p)
        p.stdin.write(request("hang"))
        p.stdin.flush()
        self.assertTrue(select.select([p.stderr], [], [], 25)[0])
        self.assertIn(b"child started", p.stderr.readline())
        return p

    def stop(self, process):
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=20)

    def test_jvm_sigkill(self):
        p = self.hanging(["java", "tests/Parent.java", *CLIENT])
        p.kill()
        self.assertEqual(-9, p.wait(5))

    def test_cgroup_and_cancellation(self):
        p = self.hanging(CLIENT)
        name, = containers()
        runtime, pid = subprocess.check_output(
            ["docker", "inspect", "-f", "{{.HostConfig.Runtime}} {{.State.Pid}}", name],
            text=True).split()
        self.assertEqual("runsc", runtime)
        relative = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::")[1]
        cgroup = Path("/sys/fs/cgroup") / relative.lstrip("/")
        self.assertEqual("64", (cgroup / "pids.max").read_text().strip())
        self.assertEqual(str(384 << 20), (cgroup / "memory.max").read_text().strip())
        self.assertEqual("0", (cgroup / "memory.swap.max").read_text().strip())
        quota, period = map(int, (cgroup / "cpu.max").read_text().split())
        self.assertEqual(0.5, quota / period)
        p.kill()
        p.wait(5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
