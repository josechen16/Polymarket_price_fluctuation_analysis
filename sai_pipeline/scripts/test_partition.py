"""Network-partition test of the publication protocol on a four-node distributed MinIO. Lecture 5 (PACELC: P).

    docker compose -f docker-compose.distributed.yml up -d --wait
    python scripts/test_partition.py                 # about 10 minutes; tears the cluster down at the end
    python scripts/test_partition.py --keep          # leave the cluster running

The cluster (docker-compose.distributed.yml) is one erasure set of 4 drives, 1 per node, parity EC:2:
a write needs 3 drives, a read 2. A partition is made by disconnecting nodes from the node-to-node
network only, so every node stays alive and reachable by its own clients: the client on the minority
side talks to a live server that cannot reach its peers. Each publisher and reader is a separate Spark
process (the real Storage code in lake.py) pinned to one node's endpoint.

Scenarios
  0 healthy        publish through node 1, read the latest run through every node
  1 minority (1|3) node 4 cut off.
                   a publish through the majority and through the minority
                   b read the latest run on both sides
                   c a publisher that wrote and validated its data through node 4, then lost contact
                     before committing (the crash-before-commit case, caused by a real partition)
                   d 20 commit races for one run id, one publisher per side
                   e heal; read through node 4 again; check what the failed publishers left behind
  2 even (2|2)     nodes 1-2 and nodes 3-4 split into two halves, each able to talk inside itself.
                   Neither half has a write quorum. Publish and read on both halves, then heal.

Results go to reports/partition_test.json.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request

from lake import AlreadyCommitted, ROOT, _s3_put_if_absent, new_run_id

COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.distributed.yml")]
PROJECT = "nba-minio-dist"
FABRIC, FABRIC_B = f"{PROJECT}_fabric", f"{PROJECT}_fabric_b"
BUCKET = "nba-part"
PORT = {n: 9100 + n for n in (1, 2, 3, 4)}
ENDPOINT = {n: f"http://127.0.0.1:{PORT[n]}" for n in PORT}
ROWS = 200_000
# Fail fast instead of retrying for minutes: one attempt, short timeouts.
FAST_FAIL = {"spark.hadoop.fs.s3a.attempts.maximum": "1", "spark.hadoop.fs.s3a.retry.limit": "1",
             "spark.hadoop.fs.s3a.retry.interval": "500ms", "spark.hadoop.fs.s3a.retry.throttle.limit": "1",
             "spark.hadoop.fs.s3a.retry.throttle.interval": "500ms",
             "spark.hadoop.fs.s3a.connection.establish.timeout": "5s", "spark.hadoop.fs.s3a.connection.timeout": "15s"}


# ---------------------------------------------------------------- worker (one Spark process per call)
def worker(args):
    from pyspark.sql import functions as F
    from lake import Storage, make_spark
    spark = make_spark(f"partition-{args.action}", "local[2]", 4, "minio", extra=FAST_FAIL)
    store = Storage(spark, f"s3a://{BUCKET}")
    out = {"action": args.action, "node": args.node, "run_id": args.run_id}
    stage, t0 = "start", time.perf_counter()
    try:
        if args.action == "publish":
            stage = "write"
            df = spark.range(ROWS).select(F.col("id"), (F.col("id") % 97).alias("bucket"), F.rand(7).alias("x"))
            df.repartition(4).write.parquet(store.uri("runs", args.run_id, "t"))
            stage = "validate"
            n = spark.read.parquet(store.uri("runs", args.run_id, "t")).count()
            assert n == ROWS, f"read back {n} rows"
            stage = "list"
            objects = store.list_objects("runs", args.run_id, "t")
            if args.pause_before_commit:
                print("READY_TO_COMMIT", flush=True)
                sys.stdin.readline()                     # the orchestrator partitions the node, then says go
            stage = "commit"
            store.commit(args.run_id, {"objects": {"t": objects}, "row_counts": {"t": n}, "publisher_node": args.node})
            stage = "committed"
        else:
            stage = "list_runs"
            runs = store.committed_runs()
            stage = "latest"
            latest = store.latest_committed()
            manifest = store.manifest(latest)
            stage = "read"
            keys = [store.uri(o["key"]) for o in manifest["objects"]["t"]]
            n = spark.read.parquet(*keys).count()
            out.update({"committed_runs": len(runs), "latest": latest, "rows": n, "rows_match": n == manifest["row_counts"]["t"],
                        "publisher_node": manifest.get("publisher_node")})
            stage = "done"
        out["ok"] = True
    except Exception as error:                       # noqa: BLE001 - every failure is a result here
        out.update({"ok": False, "error": f"{type(error).__name__}: {str(error).splitlines()[0][:300]}"})
    out.update({"stage": stage, "seconds": round(time.perf_counter() - t0, 2)})
    print("RESULT " + json.dumps(out), flush=True)
    spark.stop()


# ---------------------------------------------------------------- orchestrator
def sh(*cmd, check=True):
    return subprocess.run(cmd, capture_output=True, text=True, check=check)


def container(n):
    return f"{PROJECT}-minio{n}-1"


def spawn(action, node, run_id=None, pause=False):
    env = {**os.environ, "MINIO_ENDPOINT": ENDPOINT[node]}
    cmd = [sys.executable, __file__, "worker", action, "--node", str(node)] + (["--run-id", run_id] if run_id else [])
    if pause:
        cmd.append("--pause-before-commit")
    return subprocess.Popen(cmd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)


def result_of(proc, timeout=300):
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        return {"ok": False, "stage": "timeout", "error": f"no answer within {timeout} s"}
    line = next((l for l in out.splitlines() if l.startswith("RESULT ")), None)
    return json.loads(line[7:]) if line else {"ok": False, "stage": "crash", "error": out[-300:]}


def run(action, node, run_id=None):
    r = result_of(spawn(action, node, run_id))
    print(f"  {action:7s} via node {node}: {'ok' if r['ok'] else 'FAILED at ' + r['stage']} "
          f"({r.get('seconds', '?')} s) {r.get('latest', '') or r.get('error', '')[:110]}", flush=True)
    return r


def health(n):
    try:
        return urllib.request.urlopen(f"{ENDPOINT[n]}/minio/health/cluster", timeout=3).status
    except urllib.error.HTTPError as error:
        return error.code
    except Exception:                                # noqa: BLE001
        return 0


def wait_health(expected: dict, limit=90):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < limit:
        if all(health(n) == code for n, code in expected.items()):
            return round(time.perf_counter() - t0, 1)
        time.sleep(0.5)
    raise RuntimeError(f"cluster health did not reach {expected}: {[health(n) for n in PORT]}")


def isolate(nodes):
    for n in nodes:
        sh("docker", "network", "disconnect", FABRIC, container(n))


def split_halves():
    sh("docker", "network", "create", "--internal", FABRIC_B)
    for n in (3, 4):
        sh("docker", "network", "disconnect", FABRIC, container(n))
        sh("docker", "network", "connect", "--alias", f"n{n}", FABRIC_B, container(n))


def heal():
    for n in PORT:
        inspect = json.loads(sh("docker", "inspect", container(n)).stdout)[0]["NetworkSettings"]["Networks"]
        if FABRIC_B in inspect:
            sh("docker", "network", "disconnect", FABRIC_B, container(n))
        if FABRIC not in inspect or FABRIC_B in inspect:
            sh("docker", "network", "connect", "--alias", f"n{n}", FABRIC, container(n), check=False)
    sh("docker", "network", "rm", FABRIC_B, check=False)
    return wait_health({n: 200 for n in PORT})


class Conf(dict):
    """The four Hadoop keys _s3_put_if_absent reads, for one node's endpoint."""
    def __init__(self, node):
        super().__init__({"fs.s3a.endpoint": ENDPOINT[node], "fs.s3a.access.key": "minioadmin",
                          "fs.s3a.secret.key": "minioadmin", "fs.s3a.endpoint.region": "us-east-1"})


def commit_race(trials: int) -> dict:
    """One publisher per side of the partition commits a different manifest for the same run id.
    Under raceruns/, so these manifest-only runs never become the latest data run."""
    outcomes = []
    for _ in range(trials):
        run_id = new_run_id("race-")
        barrier, got = threading.Barrier(2), {}

        def commit(node):
            body = json.dumps({"run_id": run_id, "publisher_node": node}).encode()
            barrier.wait()
            t0 = time.perf_counter()
            try:
                got[node] = ("committed" if _s3_put_if_absent(Conf(node), f"s3a://{BUCKET}/raceruns/{run_id}/_manifest.json", body)
                             else "refused: already committed")
            except Exception as error:               # noqa: BLE001
                got[node] = f"error: {type(error).__name__}: {str(error)[:120]}"
            got[f"{node}_s"] = round(time.perf_counter() - t0, 3)

        threads = [threading.Thread(target=commit, args=(n,)) for n in (1, 4)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        outcomes.append({"run_id": run_id, **{str(k): v for k, v in got.items()}})
    return {"trials": trials, "majority_committed": sum(o["1"] == "committed" for o in outcomes),
            "minority_committed": sum(o["4"] == "committed" for o in outcomes),
            "minority_errors": sorted({o["4"].split(":")[0] + ": " + o["4"].split(":")[1].strip() for o in outcomes if o["4"].startswith("error")}),
            "minority_seconds_median": sorted(o["4_s"] for o in outcomes)[trials // 2],
            "run_ids": [o["run_id"] for o in outcomes], "detail": outcomes[:3]}


def manifest_on(node, run_id, prefix="runs"):
    """GET a manifest through one node (anonymous reads are not allowed, so use mc inside that node)."""
    p = sh("docker", "exec", container(node), "sh", "-c",
           f"mc alias set l http://localhost:9000 minioadmin minioadmin >/dev/null && mc cat l/{BUCKET}/{prefix}/{run_id}/_manifest.json",
           check=False)
    return json.loads(p.stdout) if p.returncode == 0 else None


def peer_view(node):
    """Which servers this node itself reports online (mc admin info, run inside that node)."""
    p = sh("docker", "exec", container(node), "sh", "-c",
           "mc alias set l http://localhost:9000 minioadmin minioadmin >/dev/null && mc admin info l --json", check=False)
    try:
        return {s["endpoint"].split(":")[0]: s["state"] for s in json.loads(p.stdout)["info"]["servers"]}
    except Exception:                                # noqa: BLE001
        return f"unanswered: {(p.stdout + p.stderr).strip()[:120]}"


def objects_under(node, prefix):
    p = sh("docker", "exec", container(node), "sh", "-c",
           f"mc alias set l http://localhost:9000 minioadmin minioadmin >/dev/null && mc ls --recursive l/{BUCKET}/{prefix}", check=False)
    return [l.split()[-1] for l in p.stdout.splitlines() if l.strip()]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--keep", action="store_true", help="leave the cluster running")
    parser.add_argument("--race-trials", type=int, default=20)
    args = parser.parse_args()
    sh(*COMPOSE, "up", "-d", "--wait")
    heal()
    info = json.loads(sh("docker", "exec", container(1), "sh", "-c",
                         "mc alias set l http://localhost:9000 minioadmin minioadmin >/dev/null && mc admin info l --json").stdout)["info"]
    sh("docker", "exec", container(1), "sh", "-c", f"mc alias set l http://localhost:9000 minioadmin minioadmin >/dev/null && mc mb --ignore-existing l/{BUCKET}")
    report = {"measured_at_utc": datetime.now(timezone.utc).isoformat(), "minio_image": "minio/minio:RELEASE.2025-04-22T22-12-26Z",
              "cluster": {"nodes": 4, "drives_per_set": info["backend"]["totalDrivesPerSet"], "parity": info["backend"]["standardSCParity"],
                          "write_quorum_drives": 3, "read_quorum_drives": 2},
              "rows_per_published_table": ROWS, "scenarios": {}}
    try:
        print("0 healthy", flush=True)
        h = new_run_id("healthy-")
        s0 = {"publish_node1": run(*("publish", 1, h))}
        s0.update({f"read_node{n}": run("read", n) for n in PORT})
        report["scenarios"]["0_healthy"] = s0

        print("1 minority: node 4 cut off from nodes 1-3", flush=True)
        isolate([4])
        s1 = {"detected_after_s": wait_health({1: 200, 2: 200, 3: 200, 4: 503}), "peer_view": {1: peer_view(1), 4: peer_view(4)}}
        # 1c first: a publisher on node 4 writes and validates while healthy... (needs a healthy start, so heal briefly)
        heal()
        lost = new_run_id("lostcontact-")
        proc = spawn("publish", 4, lost, pause=True)
        while (line := proc.stdout.readline()) and "READY_TO_COMMIT" not in line:
            pass
        isolate([4])
        wait_health({1: 200, 4: 503})
        proc.stdin.write("go\n")
        proc.stdin.flush()
        s1["c_wrote_then_lost_contact_node4"] = result_of(proc)
        print(f"  publish via node 4, partitioned before commit: {s1['c_wrote_then_lost_contact_node4']}", flush=True)
        m1, p4 = new_run_id("majority-"), new_run_id("minority-")
        s1["a_publish_node1"] = run("publish", 1, m1)
        s1["a_publish_node4"] = run("publish", 4, p4)
        s1["b_read_node1"] = run("read", 1)
        s1["b_read_node4"] = run("read", 4)
        print("  commit races across the partition ...", flush=True)
        s1["d_commit_race"] = race = commit_race(args.race_trials)
        print(f"  majority committed {race['majority_committed']}/{race['trials']}, minority {race['minority_committed']}", flush=True)
        s1["e_heal_s"] = heal()
        s1["e_read_node4_after_heal"] = run("read", 4)
        s1["e_after_heal"] = {
            "lost_contact_run_committed": manifest_on(4, lost) is not None,
            "lost_contact_run_objects_left": len(objects_under(1, f"runs/{lost}/")),
            "minority_run_committed": manifest_on(1, p4) is not None,
            "minority_run_objects_left": len(objects_under(1, f"runs/{p4}/")),
            "race_manifests_all_from_node1_on_every_node": all(
                (manifest_on(n, r, "raceruns") or {}).get("publisher_node") == 1 for r in race["run_ids"] for n in PORT)}
        print(f"  after heal: {s1['e_after_heal']}", flush=True)
        report["scenarios"]["1_minority"] = s1

        print("2 even split: nodes 1-2 | nodes 3-4", flush=True)
        split_halves()
        s2 = {"detected_after_s": wait_health({1: 503, 2: 503, 3: 503, 4: 503}), "peer_view": {1: peer_view(1), 3: peer_view(3)}}
        e1, e3 = new_run_id("half12-"), new_run_id("half34-")
        s2["publish_node1"] = run("publish", 1, e1)
        s2["publish_node3"] = run("publish", 3, e3)
        s2["read_node1"] = run("read", 1)
        s2["read_node3"] = run("read", 3)
        s2["heal_s"] = heal()
        s2["after_heal"] = {"half12_committed": manifest_on(1, e1) is not None, "half34_committed": manifest_on(1, e3) is not None,
                            "read_node3": run("read", 3)}
        report["scenarios"]["2_even_split"] = s2
    finally:
        heal()
        (ROOT / "reports/partition_test.json").write_text(json.dumps(report, indent=2))
        if not args.keep:
            sh(*COMPOSE, "down", "-v", check=False)
    print(json.dumps(report, indent=2)[:3000])


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "worker":
        p = argparse.ArgumentParser()
        p.add_argument("_w")
        p.add_argument("action", choices=["publish", "read"])
        p.add_argument("--node", type=int, required=True)
        p.add_argument("--run-id")
        p.add_argument("--pause-before-commit", action="store_true")
        worker(p.parse_args())
    else:
        main()
