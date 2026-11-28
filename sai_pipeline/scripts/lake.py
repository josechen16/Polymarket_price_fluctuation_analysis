"""Shared Spark session, storage, and snapshot-publication helpers for the NBA lake.

Storage is addressed by a URI root so the same code writes to the local filesystem
(file:///.../data/lake) or to MinIO through the S3A connector (s3a://nba-lake).
Publication protocol (per run):
  1. every table is written under   <root>/runs/<run_id>/...   (a fresh prefix, never reused)
  2. the run is validated by reading what was written back from storage
  3. _manifest.json (row counts, validation, input fingerprints) is written LAST, as one atomic
     create-if-absent: a hard link of a complete temp file on local disk, a conditional PUT
     (If-None-Match: *) on S3/MinIO. Of any number of concurrent committers exactly one wins, and
     readers never see a partial manifest. A run prefix without _manifest.json is incomplete and
     consumers must ignore it. There is no mutable "latest" pointer; readers choose a committed run id.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import shutil
import sys
import time
import urllib.parse
import uuid

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
LOCAL_LAKE = ROOT / "data/lake"
MANIFEST = "_manifest.json"
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.4.1"  # matches the Hadoop client bundled with PySpark 4.0.1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def new_run_id(prefix: str = "") -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}{stamp}-{uuid.uuid4().hex[:6]}"


def make_spark(app: str, master: str = "local[8]", shuffle_partitions: int = 16, storage: str = "local",
               ui: bool = False, driver_memory: str = "6g", extra: dict | None = None) -> SparkSession:
    if not os.environ.get("JAVA_HOME"):
        java = shutil.which("java")
        require(java is not None, "Java 17+ is required; java was not found on PATH")
        home = Path(java).resolve().parent.parent
        if (home / "release").exists():
            os.environ["JAVA_HOME"] = str(home)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    scratch = ROOT / ".spark-scratch"
    scratch.mkdir(exist_ok=True)
    builder = (SparkSession.builder.appName(app).master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # Publisher Parquet uses TIMESTAMP(NANOS); Spark reads it as int64 nanoseconds.
        .config("spark.sql.legacy.parquet.nanosAsLong", "true")
        .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1")
        .config("spark.local.dir", str(scratch)).config("spark.sql.warehouse.dir", str(scratch / "warehouse"))
        .config("spark.ui.enabled", str(ui).lower()).config("spark.ui.showConsoleProgress", "false"))
    if storage == "minio":
        builder = (builder.config("spark.jars.packages", HADOOP_AWS)
            .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://127.0.0.1:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin"))
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"))
    # Opt-in event log, so a finished run can be inspected later in the Spark History Server
    # (scripts/capture_spark_ui.py). Unset by default: benchmarks and normal runs write nothing extra.
    if os.environ.get("SPARK_EVENTLOG_DIR"):
        events = Path(os.environ["SPARK_EVENTLOG_DIR"]).resolve()
        events.mkdir(parents=True, exist_ok=True)
        builder = (builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", str(events)))   # plain path: Spark builds the URI (the project path has spaces)
    for key, value in (extra or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def local_uri(path: Path) -> str:
    # Hadoop does not percent-decode file: URIs, so a path with spaces must stay unencoded.
    return "file://" + str(path.resolve())


def lake_root(storage: str) -> str:
    return local_uri(LOCAL_LAKE) if storage == "local" else os.environ.get("LAKE_URI", "s3a://nba-lake")


class AlreadyCommitted(ValueError):
    """The manifest already exists: someone else committed this run first."""


def _local_put_if_absent(target: Path, data: bytes) -> bool:
    """Write a complete temp file, then hard-link it to the target. link() fails if the target exists,
    atomically (POSIX), so exactly one of any number of racing writers succeeds, and the target is
    never visible half-written."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    try:
        with open(tmp, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(tmp, target)
            return True
        except FileExistsError:
            return False
    finally:
        tmp.unlink(missing_ok=True)


def _s3_put_if_absent(conf, uri: str, data: bytes) -> bool:
    """Conditional PUT (If-None-Match: *) against the S3A endpoint, signed with AWS SigV4.
    S3 and MinIO evaluate the condition and the write as one step: 200 = created, 412 = already exists.
    409 means a concurrent conditional write to the same key is in flight; retry and expect 412."""
    parsed = urllib.parse.urlsplit(uri)
    endpoint = urllib.parse.urlsplit(conf.get("fs.s3a.endpoint"))
    access, secret = conf.get("fs.s3a.access.key"), conf.get("fs.s3a.secret.key")
    region = conf.get("fs.s3a.endpoint.region") or "us-east-1"
    path = "/" + parsed.netloc + "/" + "/".join(urllib.parse.quote(p, safe="-_.~") for p in parsed.path.strip("/").split("/"))
    payload_hash = hashlib.sha256(data).hexdigest()
    for attempt in range(6):
        now = datetime.now(timezone.utc)
        amz_date, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
        headers = {"host": endpoint.netloc, "if-none-match": "*", "x-amz-content-sha256": payload_hash, "x-amz-date": amz_date}
        signed = ";".join(sorted(headers))
        canonical = "\n".join(["PUT", path, "", *(f"{k}:{headers[k]}" for k in sorted(headers)), "", signed, payload_hash])
        scope = f"{day}/{region}/s3/aws4_request"
        to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])
        key = ("AWS4" + secret).encode()
        for part in (day, region, "s3", "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
        headers["authorization"] = f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={signature}"
        connection = (http.client.HTTPSConnection if endpoint.scheme == "https" else http.client.HTTPConnection)(endpoint.netloc, timeout=30)
        try:
            connection.request("PUT", path, body=data, headers={**headers, "content-length": str(len(data))})
            response = connection.getresponse()
            body = response.read()
        finally:
            connection.close()
        if response.status == 200:
            return True
        if response.status == 412:
            return False
        if response.status == 409:
            time.sleep(0.05 * 2 ** attempt)
            continue
        raise OSError(f"conditional PUT {uri} failed: HTTP {response.status} {body[:300]!r}")
    raise OSError(f"conditional PUT {uri}: still conflicting after retries")


class Storage:
    """Thin wrapper over the Hadoop FileSystem API, so local disk and S3A behave the same."""

    def __init__(self, spark: SparkSession, root: str):
        self.spark, self.root = spark, root.rstrip("/")
        jvm = spark.sparkContext._jvm
        self._Path = jvm.org.apache.hadoop.fs.Path
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()
        self.fs = self._Path(self.root).getFileSystem(self._conf)

    def uri(self, *parts: str) -> str:
        return "/".join([self.root, *parts])

    def exists(self, *parts: str) -> bool:
        return self.fs.exists(self._Path(self.uri(*parts)))

    def write_text(self, text: str, *parts: str, overwrite: bool = False):
        stream = self.fs.create(self._Path(self.uri(*parts)), overwrite)
        try:
            stream.write(bytearray(text.encode()))
        finally:
            stream.close()

    def read_text(self, *parts: str) -> str:
        stream = self.fs.open(self._Path(self.uri(*parts)))
        reader = self.spark.sparkContext._jvm.java.io.BufferedReader(
            self.spark.sparkContext._jvm.java.io.InputStreamReader(stream, "UTF-8"))
        try:
            return "\n".join(iter(reader.readLine, None))
        finally:
            reader.close()

    def list_dirs(self, *parts: str) -> list[str]:
        path = self._Path(self.uri(*parts))
        if not self.fs.exists(path):
            return []
        return sorted(s.getPath().getName() for s in self.fs.listStatus(path) if s.isDirectory())

    def list_objects(self, *parts: str) -> list[dict]:
        """Data files under a table prefix, relative to the lake root (markers like _SUCCESS skipped)."""
        iterator = self.fs.listFiles(self._Path(self.uri(*parts)), True)
        root_path = self._Path(self.root).toUri().getPath().rstrip("/")
        objects = []
        while iterator.hasNext():
            status = iterator.next()
            name = status.getPath().getName()
            if not name.startswith(("_", ".")):
                key = status.getPath().toUri().getPath()[len(root_path) + 1:]
                objects.append({"key": key, "bytes": status.getLen()})
        return sorted(objects, key=lambda o: o["key"])

    def file_stats(self, *parts: str) -> dict:
        """Count data files and bytes under a table prefix (small-file diagnostics)."""
        objects = self.list_objects(*parts)
        return {"files": len(objects), "bytes": sum(o["bytes"] for o in objects)}

    def put_if_absent(self, data: bytes, *parts: str) -> bool:
        """Atomically create a complete object only if it does not exist. True if this call created it."""
        uri = self.uri(*parts)
        scheme = urllib.parse.urlsplit(uri).scheme
        if scheme == "file":
            return _local_put_if_absent(Path(urllib.parse.urlsplit(uri).path), data)
        if scheme in {"s3a", "s3"}:
            return _s3_put_if_absent(self._conf, uri, data)
        raise ValueError(f"no atomic create-if-absent for scheme {scheme!r}")

    def put_file(self, local: Path, *parts: str):
        self.fs.copyFromLocalFile(False, True, self._Path(local_uri(local)), self._Path(self.uri(*parts)))

    # ---- snapshot protocol -------------------------------------------------------------
    def commit(self, run_id: str, manifest: dict):
        """One atomic create-if-absent of the manifest; raises AlreadyCommitted if any committer got there first."""
        manifest = {**manifest, "run_id": run_id, "committed_at_utc": datetime.now(timezone.utc).isoformat()}
        body = json.dumps(manifest, indent=2, default=str).encode()
        if not self.put_if_absent(body, "runs", run_id, MANIFEST):
            raise AlreadyCommitted(f"run {run_id} is already committed")

    def committed_runs(self) -> list[str]:
        return [r for r in self.list_dirs("runs") if self.exists("runs", r, MANIFEST)]

    def latest_committed(self) -> str:
        runs = self.committed_runs()
        require(runs, f"no committed runs under {self.uri('runs')}")
        # Order by the commit time recorded in each manifest, not by run-id spelling.
        return max(runs, key=lambda r: self.manifest(r)["committed_at_utc"])

    def manifest(self, run_id: str) -> dict:
        require(self.exists("runs", run_id, MANIFEST), f"run {run_id} has no committed manifest; refusing to read it")
        return json.loads(self.read_text("runs", run_id, MANIFEST))
