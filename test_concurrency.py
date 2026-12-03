import json
import os
import subprocess
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import URLError
from urllib.request import Request, urlopen

from test_recovery import ROOT, free_port


class ConcurrencyTest(unittest.TestCase):
    def test_distinct_workflows_dispatch_in_parallel(self):
        self.assertEqual(self.run_workload(2, 2), 2)

    def run_workload(self, workers, count):
        received = set()
        lock = threading.Lock()
        ready = threading.Event()
        simultaneous = 0

        class Receiver(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                if self.path == "/process":
                    nonlocal simultaneous
                    with lock:
                        simultaneous += 1
                        received.add(self.headers["Idempotency-Key"])
                        if simultaneous == workers:
                            ready.set()
                    ready.wait(timeout=0.55)
                    with lock:
                        simultaneous -= 1
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_):
                pass

        with TemporaryDirectory() as directory, ThreadingHTTPServer(("127.0.0.1", 0), Receiver) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            port = free_port()
            token = os.urandom(24).hex()
            env = dict(os.environ, BRIDGE_PORT=str(port), BRIDGE_DB=str(Path(directory) / "workflows.db"),
                       BRIDGE_WRITER_TOKEN=token, BRIDGE_READER_TOKEN=os.urandom(24).hex(),
                       BRIDGE_WEBHOOK_SECRET=os.urandom(24).hex(), BRIDGE_WORKERS=str(workers),
                       BRIDGE_LEGACY=f"http://127.0.0.1:{server.server_port}")
            proc = subprocess.Popen(["node", "gateway.ts"], cwd=ROOT, env=env)
            try:
                def call(path, data=None, key=None):
                    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
                    if key:
                        headers["Idempotency-Key"] = key
                    with urlopen(Request(f"http://127.0.0.1:{port}" + path, data, headers), timeout=2) as response:
                        return json.load(response)

                for _ in range(100):
                    try:
                        call("/healthz")
                        break
                    except URLError:
                        time.sleep(0.03)
                else:
                    self.fail("gateway never became ready")
                def submit(key):
                    return call("/v1/workflows", b'{"reference":"synthetic"}', key)["id"]

                with ThreadPoolExecutor(max_workers=4) as pool:
                    ids = list(pool.map(submit, [str(i) for i in range(count)] * 2))
                self.assertEqual(ids[:count], ids[count:])
                self.assertTrue(ready.wait(timeout=2), "independent calls did not overlap")
                self.assertEqual(len(received), count)
                for ident in ids[:count]:
                    for _ in range(100):
                        result = call("/v1/workflows/" + ident)
                        if result["state"] == "completed":
                            break
                        time.sleep(0.025)
                    else:
                        self.fail("workflow did not finish")
                    self.assertEqual([x["event"] for x in result["history"]].count("legacy_attempt"), 1)
                return len(received)
            finally:
                proc.kill()
                proc.wait(timeout=5)
                server.shutdown()
                thread.join(timeout=5)
