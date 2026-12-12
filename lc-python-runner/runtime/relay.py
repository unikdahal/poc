"""Single-destination TCP relay for one guest. No DNS, HTTP parsing or proxy commands."""
import ipaddress
import select
import socket
import sys
import time


def forward(client, upstream):
    peers = {client: upstream, upstream: client}
    deadline = time.monotonic() + 30
    remaining = 16 << 20
    while peers and remaining and time.monotonic() < deadline:
        for source in select.select(list(peers), [], [], 3)[0]:
            data = source.recv(min(65536, remaining))
            if not data:
                peers.pop(source).shutdown(socket.SHUT_WR)
            else:
                remaining -= len(data)
                peers[source].sendall(data)


if __name__ == "__main__":
    subnet = ipaddress.ip_network(sys.argv[1])
    address = str(ipaddress.IPv4Address(sys.argv[2]))
    port = int(sys.argv[3])
    with socket.create_server(("0.0.0.0", 8443), backlog=4) as server:
        for _ in range(128):
            client, (source, _) = server.accept()
            with client:
                if ipaddress.ip_address(source) not in subnet:
                    continue
                try:
                    client.settimeout(3)
                    with socket.create_connection((address, port), timeout=3) as upstream:
                        forward(client, upstream)
                except OSError:
                    pass
