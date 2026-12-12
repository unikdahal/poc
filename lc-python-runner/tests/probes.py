"""Isolated test image only. Each probe is a summary over an empty group."""
import os
from pathlib import Path
import resource
import signal
import socket
import sys
import time


def isolation(_):
    assert os.getuid() == 65532
    assert "LC_HOST_CANARY" not in os.environ
    for name in ("/var/run/docker.sock", "/run/lc/runner.sock", "/tmp/host-canary",
                 "/var/run/secrets/kubernetes.io/serviceaccount/token", "/tmp/guest-canary"):
        assert not Path(name).exists(), name
    Path("/tmp/guest-canary").write_text("private")
    try:
        Path("/opt/lc/worker.py").write_text("bad")
        raise AssertionError("writable system image")
    except OSError:
        pass
    assert os.getpid() == 1
    assert "0000000000000000" in next(
        line for line in Path("/proc/self/status").read_text().splitlines() if line.startswith("CapEff:"))
    return {"x": [1]}


def network(_):
    for address in ("127.0.0.1", "169.254.169.254", "10.96.0.1", "1.1.1.1", "::1"):
        try:
            socket.create_connection((address, 443), timeout=0.5).close()
            raise AssertionError(f"unexpected connection to {address}")
        except OSError:
            pass
    assert set(name for _, name in socket.if_nameindex()) <= {"lo"}
    return {"x": [1]}


def limits(_):
    assert resource.getrlimit(resource.RLIMIT_NOFILE)[1] == 128
    assert resource.getrlimit(resource.RLIMIT_NPROC)[1] == 32
    return {"x": [1]}


def hang(_):
    if os.fork() == 0:
        os.setsid()
        time.sleep(600)
    print("child started", flush=True)
    time.sleep(600)


def crash(_):
    print("stdout before signal", flush=True)
    print("stderr before signal", file=sys.stderr, flush=True)
    os.kill(os.getpid(), signal.SIGKILL)


def oom(_):
    print("before memory pressure", flush=True)
    blocks = []
    while True:
        blocks.append(bytearray(8 * 1024 * 1024))


def allowed(_):
    with socket.create_connection(("lc-service", 8443), timeout=3) as upstream:
        upstream.sendall(b"GET / HTTP/1.0\r\nHost: service\r\n\r\n")
        assert b"200 OK" in upstream.recv(256)
    for address in [("10.177.15.2", 8080), ("lc-service", 8080), ("169.254.169.254", 80), ("1.1.1.1", 443),
                    ("10.96.0.1", 443), ("127.0.0.1", 8080)]:
        try:
            socket.create_connection(address, timeout=.4).close()
            raise AssertionError(f"unapproved destination {address}")
        except OSError:
            pass
    return {"x": [1]}


def pod(group):
    assert os.getuid() == 65532
    assert not Path("/var/run/secrets/kubernetes.io/serviceaccount/token").exists()
    assert not Path("/run/lc/runner.sock").exists()
    Path("/tmp/probe").write_text("ok")
    assert "0000000000000000" in next(
        line for line in Path("/proc/self/status").read_text().splitlines() if line.startswith("CapEff:"))
    return network(group)
