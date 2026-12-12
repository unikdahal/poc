#!/usr/bin/env python3
"""Node service. Never expose Docker or this socket to a worker."""
import argparse
import contextlib
import fcntl
import os
from pathlib import Path
import re
import select
import socket
import subprocess
import sys
import threading
import time
import traceback
import uuid

LABEL = "io.lc.managed=runner-v1"
DOCKER = "/usr/bin/docker"


def docker(*args, timeout=15):
    return subprocess.check_output([DOCKER, *args], timeout=timeout, text=True).strip()


def command(image, name):
    return ["create", "--pull=never", "--runtime=runsc", "--name", name, "--label", LABEL,
            "-i", "--network=none", "--ipc=private", "--cgroupns=private", "--read-only",
            "--user=65532:65532", "--cap-drop=ALL", "--security-opt=no-new-privileges",
            "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=32m,mode=1777", "--shm-size=8m",
            "--memory=384m", "--memory-swap=384m", "--cpus=0.5", "--pids-limit=64",
            "--ulimit=nproc=32:32", "--ulimit=nofile=128:128", "--ulimit=core=0:0",
            "--log-driver=none", "--stop-timeout=1", "--entrypoint=/usr/local/bin/python",
            image, "-I", "-B", "-u", "/opt/lc/worker.py"]


def execute(control, image, files):
    name = f"lc-{uuid.uuid4().hex}"
    process = None
    try:
        docker(*command(image, name))
        if select.select([control], [], [], 0)[0]:
            return 125
        process = subprocess.Popen([DOCKER, "start", "-ai", name],
                                   stdin=files[0], stdout=files[1], stderr=files[2])
        with contextlib.ExitStack() as stack:
            fd = os.pidfd_open(process.pid)
            stack.callback(os.close, fd)
            ready, _, _ = select.select([control, fd], [], [], 300)
            if fd not in ready:
                return 124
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


def serve(control, images, slots):
    with control, contextlib.ExitStack() as stack:
        stack.callback(slots.release)
        control.settimeout(5)
        files = []
        status = 125
        try:
            data, files, flags, _ = socket.recv_fds(control, 128, 3, socket.MSG_CMSG_CLOEXEC)
            for fd in files:
                stack.callback(os.close, fd)
            if len(files) != 3 or flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC):
                raise ValueError("invalid descriptor frame")
            image = data.decode("ascii")
            if image not in images:
                raise ValueError("unapproved image")
            status = execute(control, image, files)
        except Exception as error:
            traceback.print_exc()
            if len(files) == 3:
                with contextlib.suppress(OSError):
                    os.write(files[2], f"supervisor: {error}\n".encode())
        with contextlib.suppress(OSError):
            control.send(bytes([status]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", default="/run/lc/runner.sock")
    parser.add_argument("--slots", type=int, default=8)
    parser.add_argument("images", nargs="+")
    args = parser.parse_args()
    images = set(args.images)
    for image in images:
        if not re.fullmatch("sha256:[a-f0-9]{64}", image) or docker("image", "inspect", "-f", "{{.Id}}", image) != image:
            parser.error("only locally installed, approved image IDs are accepted")
    if docker("info", "-f", "{{.CgroupVersion}}") != "2":
        parser.error("cgroups v2 required")
    slots = threading.BoundedSemaphore(args.slots)
    with open(args.socket + ".lock", "w") as lock, socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # One broker per Docker daemon. Recover from a previous supervisor crash.
        for name in docker("ps", "-aq", "--filter", "label=" + LABEL).split():
            docker("rm", "-f", name)
        Path(args.socket).unlink(missing_ok=True)
        os.umask(0o117)
        server.bind(args.socket)
        server.listen(32)
        try:
            while True:
                connection, _ = server.accept()
                if not slots.acquire(blocking=False):
                    connection.close()
                    continue
                threading.Thread(target=serve, args=(connection, images, slots)).start()
        finally:
            Path(args.socket).unlink(missing_ok=True)


if __name__ == "__main__":
    main()
