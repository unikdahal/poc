"""Check real S3 listing and range requests with a prebuilt Ember image.

python3 tools/s3_discovery.py docker ember:review
Only the two ends of each virtual log exist. This measures discovery
and persistent listing reuse, not transfer throughput or full replay.
"""
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

LENGTH = 250_000_000
CHUNK = 64 * 1024


class Bucket(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def reply(self, data, span=None):
        self.send_response(206 if span else 200)
        self.send_header("Content-Length", str(len(data)))
        if span:
            self.send_header("Content-Range", f"bytes {span}/{LENGTH}")
        else:
            self.send_header("Content-Type", "application/xml")
        self.end_headers()
        self.wfile.write(data)

    def record(self, kind):
        with self.server.lock:
            self.server.counts[kind] += 1

    def do_HEAD(self):
        self.record("heads")
        self.send_error(404)

    def do_GET(self):
        url = urlsplit(self.path)
        q = parse_qs(url.query)
        if q.get("list-type") == ["2"] and q.get("prefix") == ["logs/"]:
            self.record("pages")
            start = int(q.get("continuation-token", [0])[0])
            entries = self.server.entries[start:start + 1000]
            end = start + len(entries)
            more = end < len(self.server.entries)
            token = f"<NextContinuationToken>{end}</NextContinuationToken>" if more else ""
            page = ('<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    '<Name>spark</Name><Prefix>logs/</Prefix>'
                    f'<IsTruncated>{str(more).lower()}</IsTruncated>{token}'
                    + ''.join(entries) + '</ListBucketResult>')
            return self.reply(page.encode())
        span = self.headers.get("Range", "").removeprefix("bytes=")
        app = url.path.split("/")[-1].removeprefix("events_1_")
        if span == f"0-{CHUNK - 1}":
            self.record("first")
            body = (f'{{"Event":"SparkListenerApplicationStart","App ID":"{app}","App Name":"{app}",'
                    '"Timestamp":1609459200000,"User":"etl"}\n'
                    '{"Event":"SparkListenerEnvironmentUpdate","Spark Properties":{}}\n')
            return self.reply(body.encode().ljust(CHUNK), span)
        if span == f"{LENGTH - CHUNK}-{LENGTH - 1}":
            self.record("last")
            body = b'\n{"Event":"SparkListenerApplicationEnd","Timestamp":1609459201000}\n'
            return self.reply(body.rjust(CHUNK), span)
        self.record("unexpected")
        self.send_error(416)


def inventory(n):
    files = {}
    for i in range(n):
        app = f"app-{i:06}"
        if i % 2:
            files[f"eventlog_v2_{app}/appstatus_{app}"] = 0
            files[f"eventlog_v2_{app}/events_1_{app}"] = LENGTH
        else:
            files[app] = LENGTH
    return [f"<Contents><Key>logs/{name}</Key><LastModified>2021-01-01T00:00:01.000Z</LastModified>"
            f"<Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>"
            for name, size in sorted(files.items())]


def exercise(runtime, image, n):
    props = Path("deploy/helm/ember/values-s3-5gb.yaml").read_text().split("sparkConf:\n")[1]
    with ThreadingHTTPServer(("127.0.0.1", 0), Bucket) as server, tempfile.TemporaryDirectory() as folder:
        server.entries = inventory(n)
        server.counts = Counter()
        server.lock = threading.Lock()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        # A private disposable directory for the image's non-root UID.
        data = Path(folder) / "data"
        data.mkdir()
        os.chmod(data, 0o777)
        args = [runtime, "run", "-d", "--network=host", "--read-only", "--pull=never",
                "--memory=5000000000", "--tmpfs", "/tmp", "-v", f"{data}:/data:z",
                "-e", "RUST_LOG=warn", image, "serve",
                "--conf", "spark.history.ui.host=127.0.0.1",
                "--conf", f"spark.history.ui.port={port}",
                "--conf", "spark.history.fs.logDirectory=s3a://spark/logs/",
                "--conf", f"spark.hadoop.fs.s3a.endpoint=http://127.0.0.1:{server.server_port}",
                "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=AnonymousAWSCredentialsProvider"]
        for line in props.splitlines():
            if line.strip() and not line.lstrip().startswith("#"):
                args.extend(["--conf", line.strip().replace(': "', '=').rstrip('"')])
        for phase in ("cold", "restart"):
            server.counts.clear()
            start = time.monotonic()
            cid = subprocess.check_output(args, text=True).strip()
            try:
                status = {}
                peak = 0
                while time.monotonic() - start < 115:
                    time.sleep(0.25)
                    try:
                        with urlopen(f"http://127.0.0.1:{port}/v2/status", timeout=4) as r:
                            status = json.load(r)
                    except OSError:
                        continue
                    peak = max(peak, status["rssBytes"] or 0)
                    if status["scansDone"] > 0:
                        break
                print(json.dumps(dict(phase=phase, seconds=round(time.monotonic()-start, 2),
                                      logical_bytes=LENGTH*n, requests=server.counts, sampled_peak_rss=peak,
                                      applications=status.get("applications"))), flush=True)
                assert status.get("applications") == n and status["scansDone"] > 0, status
                assert status["listingFailures"] == 0
                assert status["indexQueue"] == 0 and status["indexedThisRun"] == 0
                expected = Counter(pages=(len(server.entries) + 999) // 1000)
                if phase == "cold":
                    expected.update(first=n, last=n)
                assert server.counts == expected, server.counts
            finally:
                subprocess.run([runtime, "logs", "--tail", "4", cid], check=False)
                subprocess.run([runtime, "rm", "-f", cid], check=True, stdout=subprocess.DEVNULL)
        server.shutdown()


if __name__ == "__main__":
    exercise(sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 20_000)
