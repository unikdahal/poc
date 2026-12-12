#!/usr/bin/env python3
"""Node service. Never expose Docker or this socket to a worker."""
import argparse
import contextlib
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import re
import select
import socket
import subprocess
import sys
import threading
import stat
import struct
import time
import uuid

LABEL = "io.lc.managed=runner-v1"
DOCKER = "/usr/bin/docker"


def docker(*args, timeout=15):
    return subprocess.check_output([DOCKER, *args], timeout=timeout, text=True).strip()


def command(image, name, network):
    return ["create", "--pull=never", "--runtime=runsc", "--name", name, "--label", LABEL,
            "-i", *network, "--ipc=private", "--cgroupns=private", "--read-only",
            "--user=65532:65532", "--cap-drop=ALL", "--security-opt=no-new-privileges",
            "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=32m,mode=1777", "--shm-size=8m",
            "--memory=384m", "--memory-swap=384m", "--cpus=0.5", "--pids-limit=64",
            "--ulimit=nproc=32:32", "--ulimit=nofile=128:128", "--ulimit=core=0:0",
            "--log-driver=none", "--stop-timeout=1", "--entrypoint=/usr/local/bin/python",
            image, "-I", "-B", "-u", "/opt/lc/worker.py"]


def policy(path, images):
    if path is None:
        return {}
    config = json.loads(Path(path).read_text())
    cidr = ipaddress.IPv4Network(config["service_cidr"])
    private = ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"]
    if not any(cidr.subnet_of(ipaddress.IPv4Network(net)) for net in private):
        raise ValueError("expected a private Kubernetes service CIDR")
    relay = config["relay_image"]
    if not re.fullmatch("sha256:[a-f0-9]{64}", relay) or relay in images:
        raise ValueError("relay must be a separate trusted base image")
    result = {}
    for image, endpoint in config["services"].items():
        ip, port = endpoint
        if image not in images or ipaddress.IPv4Address(ip) not in cidr or not 1 <= port <= 65535:
            raise ValueError("invalid image or service endpoint")
        result[image] = (relay, str(ipaddress.IPv4Address(ip)), str(port))
    return result


@contextlib.contextmanager
def network(name, service):
    if service is None:
        yield ["--network=none"]
        return
    base, ip, port = service
    net, relay = name + "-internal", name + "-relay"
    with contextlib.ExitStack() as stack:
        docker("network", "create", "--internal", "--label", LABEL, "--opt",
               "com.docker.network.bridge.gateway_mode_ipv4=isolated", net)
        stack.callback(docker, "network", "rm", net)
        subnet = docker("network", "inspect", "-f", "{{(index .IPAM.Config 0).Subnet}}", net)
        docker("create", "--pull=never", "--runtime=runsc", "--label", LABEL, "--name", relay,
               "--network=" + net, "--user=65532:65532", "--cap-drop=ALL", "--read-only",
               "--security-opt=no-new-privileges", "--pids-limit=64", "--cpus=0.25",
               "--memory=128m", "--memory-swap=128m", "--log-driver=none",
               "--entrypoint=/usr/local/bin/python", base, "-I", "-B", "/opt/lc/relay.py",
               subnet, ip, port)
        stack.callback(docker, "rm", "-f", relay)
        docker("network", "connect", "lc-egress", relay)
        docker("start", relay)
        target = docker("inspect", "-f", '{{(index .NetworkSettings.Networks "' + net + '").IPAddress}}', relay)
        if ipaddress.IPv4Address(target) not in ipaddress.IPv4Network(subnet):
            raise ValueError("relay address outside guest network")
        yield ["--network=" + net, "--add-host=lc-service:" + target, "--dns=127.0.0.1"]


def execute(control, image, files, service, deadline):
    name = f"lc-{uuid.uuid4().hex}"
    with network(name, service) as options:
        return run_worker(control, image, files, name, options, deadline)


def run_worker(control, image, files, name, options, deadline):
    process = None
    try:
        docker(*command(image, name, options))
        if select.select([control], [], [], 0)[0]:
            return 125
        process = subprocess.Popen([DOCKER, "start", "-ai", name],
                                   stdin=files[0], stdout=files[1], stderr=files[2])
        with contextlib.ExitStack() as stack:
            fd = os.pidfd_open(process.pid)
            stack.callback(os.close, fd)
            ready, _, _ = select.select([control, fd], [], [], max(0, deadline - time.monotonic()))
            if fd not in ready:
                return 125 if control in ready else 124
            status = process.wait()
            state = docker("inspect", "-f", "{{.State.ExitCode}} {{.State.OOMKilled}}", name)
            code, oom = state.split()
            if oom == "true":
                os.write(files[2], b"\nworker cgroup out of memory\n")
            return int(code) or (125 if status else 0)
    finally:
        # Do not depend on a guest signal handler, the JVM or docker attach's stdin handling.
        try:
            docker("rm", "-f", name)
        finally:
            if process is not None and process.poll() is None:
                process.kill()
                process.wait()


def admission(path, capacity):
    tenants = {}
    images = set()
    reserved = 0
    for tenant, config in json.loads(Path(path).read_text()).items():
        count = config["slots"]
        if not re.fullmatch("[A-Za-z0-9_.-]{1,96}", tenant) or type(count) is not int or count <= 0:
            raise ValueError("invalid tenant ID or slot count")
        allowed = set(config["images"])
        images.update(allowed)
        tenants[tenant] = (allowed, threading.BoundedSemaphore(count))
        reserved += count
    if reserved > capacity or not images:
        raise ValueError("tenant reservations must fit the broker's slot budget")
    for image in images:
        if not re.fullmatch("sha256:[a-f0-9]{64}", image):
            raise ValueError("only SHA-256 image IDs are accepted")
    return tenants, images


def serve(control, tenants, slots, launch, timeout):
    started = time.monotonic()
    audit = {"event": "lc_worker", "outcome": "rejected"}
    with control, contextlib.ExitStack() as stack:
        stack.callback(slots.release)
        control.settimeout(5)
        files = []
        status = 125
        try:
            data, files, flags, _ = socket.recv_fds(control, 192, 3, socket.MSG_CMSG_CLOEXEC)
            for fd in files:
                stack.callback(os.close, fd)
            if len(files) != 3 or flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC):
                raise ValueError("invalid descriptor frame")
            tenant, image = data.decode("ascii").split("\0")
            if tenant not in tenants or image not in tenants[tenant][0]:
                raise ValueError("unapproved image or tenant")
            limit = tenants[tenant][1]
            if not limit.acquire(blocking=False):
                raise ValueError("tenant worker quota reached")
            stack.callback(limit.release)
            if not all(stat.S_ISFIFO(os.fstat(fd).st_mode) for fd in files):
                raise ValueError("only standard stream pipes are accepted")
            audit.update(tenant=tenant, image=image, outcome="infrastructure_error")
            status = launch(control, image, files, started + timeout)
            if not 0 <= status <= 255:
                status = 125
            audit["outcome"] = {0: "success", 124: "timeout", 125: "interrupted"}.get(status, "failed")
            if status == 124:
                os.write(files[2], b"worker deadline exceeded\n")
        except Exception as error:
            audit["error"] = type(error).__name__
            if len(files) == 3:
                message = str(error) if isinstance(error, (ValueError, RuntimeError, TimeoutError)) else type(error).__name__
                with contextlib.suppress(OSError):
                    os.write(files[2], f"supervisor: {message}\n".encode())
        audit.update(exit=status, duration_ms=round((time.monotonic() - started) * 1000))
        print(json.dumps(audit), file=sys.stderr, flush=True)
        with contextlib.suppress(OSError):
            control.send(bytes([status]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", default="/run/lc/runner.sock")
    backend = parser.add_mutually_exclusive_group()
    backend.add_argument("--policy")
    backend.add_argument("--kubernetes")
    parser.add_argument("--executor-uid", type=int, default=os.getuid())
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--slots", type=int, default=8)
    parser.add_argument("--tenants", required=True)
    args = parser.parse_args()
    tenants, images = admission(args.tenants, args.slots)
    if not 1 <= args.timeout <= 300:
        parser.error("timeout must be between 1 and 300 seconds")
    if args.kubernetes:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from kube import Kubernetes
        launch = Kubernetes(args.kubernetes, images).execute
    else:
        if docker("info", "-f", "{{.CgroupVersion}}") != "2":
            parser.error("cgroups v2 required")
        services = policy(args.policy, images)
        for image in images | {entry[0] for entry in services.values()}:
            if docker("image", "inspect", "-f", "{{.Id}}", image) != image:
                parser.error("approved images must be installed locally")

        def launch(control, image, files, deadline):
            return execute(control, image, files, services.get(image), deadline)
    # Keep capacity for short admission requests, including quota rejections.
    slots = threading.BoundedSemaphore(args.slots + 32)
    with open(args.socket + ".lock", "w") as lock, socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not args.kubernetes:
            # One broker per Docker daemon. Recover from a previous supervisor crash.
            for name in docker("ps", "-aq", "--filter", "label=" + LABEL).split():
                docker("rm", "-f", name)
            for net in docker("network", "ls", "-q", "--filter", "label=" + LABEL).split():
                docker("network", "rm", net)
        Path(args.socket).unlink(missing_ok=True)
        os.umask(0o117)
        server.bind(args.socket)
        server.listen(32)
        try:
            while True:
                connection, _ = server.accept()
                _, uid, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
                if uid != args.executor_uid or not slots.acquire(blocking=False):
                    connection.close()
                    continue
                threading.Thread(target=serve, args=(connection, tenants, slots, launch, args.timeout)).start()
        finally:
            Path(args.socket).unlink(missing_ok=True)


if __name__ == "__main__":
    main()
