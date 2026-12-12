#!/usr/bin/env python3
"""Unprivileged executor client. The supervisor owns the container and its lifetime."""
import os
import select
import socket
import sys


def main(image, tenant):
    parent = os.getppid()
    if os.environ.get("LC_OWNER_PID", str(parent)) != str(parent):
        return 125
    # Parent may die while the interpreter starts or between getppid and pidfd_open.
    pidfd = os.pidfd_open(parent)
    if os.getppid() != parent:
        return 125
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as control:
        control.connect(os.environ.get("LC_SOCKET", "/run/lc/runner.sock"))
        socket.send_fds(control, [(tenant + "\0" + image).encode("ascii")], [0, 1, 2])
        ready, _, _ = select.select([control, pidfd], [], [])
        if pidfd in ready:
            return 125
        status = control.recv(1)
        return status[0] if status else 125


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
