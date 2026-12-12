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
