"""Screenshot the slowest stage of finished Spark applications from their event logs.

Runs are recorded by setting SPARK_EVENTLOG_DIR before any script that uses lake.make_spark, e.g.

    SPARK_EVENTLOG_DIR=data/spark-events .venv/bin/python scripts/spark_pipeline.py --lake-subdir uicapture

This script then starts the Spark History Server on that directory (port 18080), asks its REST API for every
application's stages, picks the slowest completed stage (wall time from submission to completion), and saves
headless-Chrome screenshots (driven over the DevTools protocol, waiting for the page's JavaScript) of that stage's page, the application's stage list and its SQL query pages, plus an
index (reports/figures/spark_ui/index.json) with each stage's duration, task count, shuffle and spill numbers.

    .venv/bin/python scripts/capture_spark_ui.py --label app-2026...=pipeline_cached
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import time
import urllib.request
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports/figures/spark_ui"
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
PORT = 18080


def get(path: str):
    with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/api/v1{path}", timeout=30) as r:
        return json.loads(r.read())


def ts(value: str) -> float:
    return datetime.strptime(value.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()


class Browser:
    """Headless Chrome driven over the DevTools protocol, with a minimal standard-library WebSocket client.

    Chrome's one-shot --screenshot mode fires before the History Server's JavaScript has fetched the task table
    (about 10 s for a large app), so pages came out half-empty. This waits until the page says it is done."""

    def __init__(self, width: int = 1500, height: int = 1200, port: int = 9333):
        import tempfile
        self.profile = tempfile.mkdtemp(prefix="spark-ui-chrome-")
        self.proc = subprocess.Popen([CHROME, "--headless=new", "--disable-gpu", "--hide-scrollbars",
                                      f"--remote-debugging-port={port}", "--remote-allow-origins=*",
                                      f"--user-data-dir={self.profile}", f"--window-size={width},{height}",
                                      "about:blank"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(50):
            try:
                tabs = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/json", timeout=2).read())
                ws = next(t["webSocketDebuggerUrl"] for t in tabs if t["type"] == "page")
                break
            except Exception:
                time.sleep(0.2)
        else:
            raise RuntimeError("headless Chrome did not start")
        self._connect(ws)
        self.next_id = 0

    def _connect(self, url: str):
        import base64, socket
        from urllib.parse import urlparse
        u = urlparse(url)
        self.sock = socket.create_connection((u.hostname, u.port), timeout=120)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((f"GET {u.path} HTTP/1.1\r\nHost: {u.hostname}:{u.port}\r\nUpgrade: websocket\r\n"
                           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
        reply = b""
        while b"\r\n\r\n" not in reply:
            reply += self.sock.recv(4096)
        if b" 101 " not in reply.split(b"\r\n", 1)[0]:
            raise RuntimeError(reply[:200])
        self.buffer = reply.split(b"\r\n\r\n", 1)[1]

    def _read(self, n: int) -> bytes:
        while len(self.buffer) < n:
            chunk = self.sock.recv(1 << 20)
            if not chunk:
                raise ConnectionError("DevTools socket closed")
            self.buffer += chunk
        out, self.buffer = self.buffer[:n], self.buffer[n:]
        return out

    def _recv(self) -> dict:
        message = b""
        while True:
            b0, b1 = self._read(2)
            length = b1 & 0x7F
            if length == 126:
                length = int.from_bytes(self._read(2), "big")
            elif length == 127:
                length = int.from_bytes(self._read(8), "big")
            message += self._read(length)
            if b0 & 0x80:   # FIN: last fragment
                return json.loads(message)

    def call(self, method: str, **params):
        self.next_id += 1
        payload = json.dumps({"id": self.next_id, "method": method, "params": params}).encode()
        header = bytes([0x81])
        n = len(payload)
        header += bytes([0x80 | n]) if n < 126 else (bytes([0x80 | 126]) + n.to_bytes(2, "big") if n < 65536
                                                     else bytes([0x80 | 127]) + n.to_bytes(8, "big"))
        mask = os.urandom(4)
        self.sock.sendall(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))
        while True:
            msg = self._recv()
            if msg.get("id") == self.next_id:
                if "error" in msg:
                    raise RuntimeError(f"{method}: {msg['error']}")
                return msg.get("result", {})

    def js(self, expression: str):
        return self.call("Runtime.evaluate", expression=expression, returnByValue=True)["result"].get("value")

    def shot(self, url: str, target: Path, ready: str = "true", timeout_s: int = 180):
        import base64
        self.call("Page.navigate", url=url)
        deadline = time.time() + timeout_s
        time.sleep(1)
        # Done when the document has loaded, no "Loading ..." overlay text is visible, and the page-specific check holds.
        check = ("document.readyState === 'complete' && !/Loading .*Page/.test(document.body.innerText) && "
                 f"({ready})")
        while not self.js(check):
            if time.time() > deadline:
                raise TimeoutError(f"page not ready after {timeout_s}s: {url}")
            time.sleep(0.5)
        time.sleep(1.5)   # let tables and graphs finish drawing
        height = self.js("Math.min(document.documentElement.scrollHeight, 6000)")
        self.call("Emulation.setDeviceMetricsOverride", width=1500, height=int(height), deviceScaleFactor=1,
                  mobile=False)
        png = self.call("Page.captureScreenshot", format="png")["data"]
        target.write_bytes(base64.b64decode(png))
        self.call("Emulation.clearDeviceMetricsOverride")

    def close(self):
        self.proc.terminate()
        shutil.rmtree(self.profile, ignore_errors=True)


STAGE_READY = "document.querySelectorAll('#active-tasks-table tbody tr, table tbody tr').length > 0"
QUERY_READY = "!!document.querySelector('#plan-viz-graph svg g')"


def start_history_server(events: Path) -> subprocess.Popen:
    import pyspark
    home = Path(pyspark.__file__).parent
    env = dict(os.environ, SPARK_HOME=str(home), SPARK_LOCAL_IP="127.0.0.1")   # listen on this machine only
    if not env.get("JAVA_HOME"):
        java = Path(shutil.which("java")).resolve()
        env["JAVA_HOME"] = str(java.parent.parent)
    # A properties file, not SPARK_HISTORY_OPTS: spark-class splits that variable on spaces, and the project
    # path contains spaces. The plain path is used: Hadoop does not decode a percent-encoded file URI here.
    props = ROOT / "logs/history_server.properties"
    props.write_text(f"spark.history.fs.logDirectory={events}\nspark.history.ui.port={PORT}\n"
                     "spark.history.fs.update.interval=2s\n")
    log = open(ROOT / "logs/history_server.log", "w")
    proc = subprocess.Popen([str(home / "bin/spark-class"), "org.apache.spark.deploy.history.HistoryServer",
                             "--properties-file", str(props)], env=env, stdout=log, stderr=subprocess.STDOUT)
    for _ in range(60):
        try:
            get("/applications")
            return proc
        except Exception:
            time.sleep(1)
    proc.kill()
    raise RuntimeError("History Server did not start; see logs/history_server.log")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--events", default="data/spark-events")
    parser.add_argument("--label", action="append", default=[], help="APP_ID=name, used in file names")
    args = parser.parse_args()
    labels = dict(item.split("=", 1) for item in args.label)
    events = (ROOT / args.events).resolve()
    OUT.mkdir(parents=True, exist_ok=True)
    index = json.loads((OUT / "index.json").read_text()) if (OUT / "index.json").exists() else {}

    proc = start_history_server(events)
    browser = Browser()
    try:
        time.sleep(5)  # first scan of the log directory
        for app in get("/applications"):
            app_id, name = app["id"], labels.get(app["id"], f"{app['name']}_{app['id']}")
            stages = [s for s in get(f"/applications/{app_id}/stages") if s["status"] == "COMPLETE"]
            for s in stages:
                s["wall_s"] = round(ts(s["completionTime"]) - ts(s["submissionTime"]), 3)
            slow = max(stages, key=lambda s: s["wall_s"])
            base = f"http://127.0.0.1:{PORT}/history/{app_id}"
            browser.shot(f"{base}/stages/stage/?id={slow['stageId']}&attempt={slow['attemptId']}",
                         OUT / f"{name}_slowest_stage.png", ready=STAGE_READY)
            browser.shot(f"{base}/stages/", OUT / f"{name}_stages.png")
            queries = get(f"/applications/{app_id}/sql?details=false&length=1000")
            slow_sql = max(queries, key=lambda q: q.get("duration", 0)) if queries else None
            if slow_sql:
                browser.shot(f"{base}/SQL/execution/?id={slow_sql['id']}", OUT / f"{name}_slowest_query.png",
                             ready=QUERY_READY)
            index[name] = {
                "app_id": app_id, "app_name": app["name"], "app_duration_s": round(app["attempts"][0]["duration"] / 1e3, 1),
                "stages_completed": len(stages),
                "slowest_stage": {k: slow.get(k) for k in ("stageId", "name", "numTasks", "wall_s", "executorRunTime",
                                                           "inputBytes", "shuffleReadBytes", "shuffleWriteBytes",
                                                           "memoryBytesSpilled", "diskBytesSpilled")},
                "slowest_query": ({"id": slow_sql["id"], "duration_s": round(slow_sql["duration"] / 1e3, 2),
                                   "description": slow_sql.get("description", "")[:120]} if slow_sql else None),
                "top5_stages_by_wall_s": [(s["stageId"], s["wall_s"], s["name"][:60])
                                          for s in sorted(stages, key=lambda s: -s["wall_s"])[:5]],
            }
            print(name, json.dumps(index[name]["slowest_stage"]), flush=True)
        (OUT / "index.json").write_text(json.dumps(index, indent=2))
    finally:
        browser.close()
        proc.terminate()


if __name__ == "__main__":
    main()
