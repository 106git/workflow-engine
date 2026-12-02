from contextlib import closing
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Recovery(unittest.TestCase):
    def test_outage_restart_and_webhook_replay(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            port, legacy_port = free_port(), free_port()
            writer, reader, secret = (os.urandom(24).hex() for _ in range(3))
            environment = dict(os.environ, BRIDGE_WRITER_TOKEN=writer, BRIDGE_READER_TOKEN=reader,
                               BRIDGE_WEBHOOK_SECRET=secret, BRIDGE_PORT=str(port),
                               LEGACY_PORT=str(legacy_port), LEGACY_FAULT_FILE=str(folder / "outage"),
                               BRIDGE_DB=str(folder / "bridge.sqlite"), LEGACY_DB=str(folder / "legacy.sqlite"),
                               BRIDGE_LEGACY=f"http://127.0.0.1:{legacy_port}")
            processes = []

            def launch(*args):
                proc = subprocess.Popen(args, cwd=ROOT, env=environment)
                processes.append(proc)
                return proc

            def call(path, method="GET", token=writer, data=None, key=None):
                headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
                if key:
                    headers["Idempotency-Key"] = key
                payload = json.dumps(data).encode() if data is not None else None
                req = Request(f"http://127.0.0.1:{port}" + path, payload, headers, method=method)
                try:
                    response = urlopen(req, timeout=2)
                except HTTPError as error:
                    response = error
                with response:
                    return response.code, json.load(response)

            def wait_for(path, predicate):
                end = time.monotonic() + 12
                while time.monotonic() < end:
                    try:
                        status, body = call(path)
                    except (URLError, ConnectionError):
                        pass
                    else:
                        if status == 200 and predicate(body):
                            return body
                    time.sleep(0.07)
                self.fail(f"deadline for {path}")

            try:
                (folder / "outage").write_text("all", encoding="utf8")
                launch(sys.executable, "legacy.py")
                gateway = launch("node", "gateway.ts")
                wait_for("/healthz", lambda _: True)
                self.assertEqual(call("/v1/workflows", token="invalid")[0], 401)
                self.assertEqual(call("/v1/workflows", "POST", token=reader)[0], 403)
                self.assertEqual(call("/v1/workflows", "POST", data={"reference": 7}, key="a")[0], 400)
                code, created = call("/v1/workflows", "POST", data={"reference": "A"}, key="a")
                self.assertEqual(code, 202)
                self.assertEqual(call("/v1/workflows", "POST", data={"reference": "A"}, key="a"),
                                 (202, created))
                self.assertEqual(call("/v1/workflows", "POST", data={"reference": "B"}, key="a")[0], 409)
                path = "/v1/workflows/" + created["id"]
                wait_for(path, lambda job: job["attempts"] >= 1)
                gateway.kill()
                gateway.wait(timeout=5)
                launch("node", "gateway.ts")
                failed = wait_for(path, lambda job: job["state"] == "legacy_failed")
                self.assertEqual(failed["attempts"], 4)
                attempts = sorted(entry["at"] for entry in failed["history"]
                                  if entry["event"] == "legacy_attempt")
                self.assertGreaterEqual(attempts[3] - attempts[2], 1000)
                (folder / "outage").write_text("/webhook", encoding="utf8")
                self.assertEqual(call(path + "/replay", "POST")[0], 202)
                failure = wait_for(path, lambda job: job["state"] == "delivery_failed")
                self.assertEqual(failure["attempts"], 4)
                (folder / "outage").unlink()
                self.assertEqual(call(path + "/replay", "POST")[0], 202)
                completed = wait_for(path, lambda job: job["state"] == "completed")
                events = [row["event"] for row in completed["history"]]
                self.assertEqual(events.count("replay_requested"), 2)
                self.assertGreaterEqual(events.count("delivery_attempt"), 5)
                self.assertEqual(call(path + "/replay", "POST")[0], 409)
                with closing(sqlite3.connect(folder / "legacy.sqlite")) as db:
                    receipts = db.execute("SELECT stage, count(*) FROM receipts GROUP BY stage ORDER BY stage").fetchall()
                self.assertEqual(receipts, [("/process", 1), ("/webhook", 1)])
                if os.environ.get("BRIDGE_CHROME"):
                    subprocess.run(["node", "dashboard-smoke.mjs"], cwd=ROOT, env=environment,
                                   check=True, timeout=25)
                (folder / "outage").write_text("slow", encoding="utf8")
                code, delayed = call("/v1/workflows", "POST", data={"reference": "Slow"}, key="slow")
                self.assertEqual(code, 202)
                delayed_path = "/v1/workflows/" + delayed["id"]
                wait_for(delayed_path, lambda job: job["error"] == "TimeoutError")
                (folder / "outage").unlink()
                wait_for(delayed_path, lambda job: job["state"] == "completed")
                bad_signature = Request(f"http://127.0.0.1:{legacy_port}/webhook",
                                        b'{"id":"synthetic"}', {"Idempotency-Key": "synthetic",
                                        "X-Signature-Timestamp": str(int(time.time())),
                                        "X-Signature": "invalid"})
                with self.assertRaises(HTTPError) as rejection:
                    urlopen(bad_signature, timeout=2)
                self.assertEqual(rejection.exception.code, 403)
                rejection.exception.close()
                for _ in range(242):
                    status, _ = call("/v1/workflows", token=reader)
                    if status == 429:
                        break
                    self.assertEqual(status, 200)
                else:
                    self.fail("Fixed-window reader limit did not return 429")
                print("Observed legacy failure, circuit cooldown, hard restart, webhook failure, "
                      "two replays, one receipt per stage, timeout recovery, signature rejection and rate limiting.")
            finally:
                for proc in reversed(processes):
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
