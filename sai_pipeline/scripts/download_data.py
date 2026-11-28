"""Download a pinned public dataset snapshot and the supplied ESPN game.

Run: python3 scripts/download_data.py
Uses Python's standard library. Downloads are verified against HF SHA-256 hashes.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
REPO = "https://huggingface.co/datasets/epinnock/polymarket-nba"
API = "https://huggingface.co/api/datasets/epinnock/polymarket-nba"


def fetch(url):
    with urllib.request.urlopen(url, timeout=120) as response:
        return response.read()


def sha256(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    RAW.mkdir(parents=True, exist_ok=True)
    manifest_path = ROOT / "data" / "download_manifest.json"
    if manifest_path.exists():
        revision = json.loads(manifest_path.read_text())["revision"]
    else:
        revision = json.loads(fetch(API))["sha"]
    tree_bytes = fetch(f"{API}/tree/{revision}?recursive=true&expand=false")
    (RAW / "hf_tree.json").write_bytes(tree_bytes)
    tree = json.loads(tree_bytes)
    files = [f for f in tree if f["path"].endswith(".parquet")]
    manifest = {"dataset": REPO, "revision": revision,
                "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
                "total_expected_bytes": sum(f["size"] for f in files), "files": []}
    manifest_path.write_text(json.dumps(manifest, indent=2))
    (RAW / "dataset_README.md").write_bytes(fetch(f"{REPO}/raw/{revision}/README.md"))

    def download(entry):
        relative = entry["path"]
        target = RAW / "polymarket" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        expected_hash = entry["lfs"]["oid"]
        url = f"{REPO}/resolve/{revision}/{relative}?download=true"
        if not (target.exists() and target.stat().st_size == entry["size"]
                and sha256(target) == expected_hash):
            tmp = target.with_suffix(target.suffix + ".part")
            for attempt in range(4):
                try:
                    with urllib.request.urlopen(url, timeout=180) as response, tmp.open("wb") as stream:
                        for chunk in iter(lambda: response.read(8 * 1024 * 1024), b""):
                            stream.write(chunk)
                    if tmp.stat().st_size != entry["size"] or sha256(tmp) != expected_hash:
                        raise ValueError(f"Size/hash mismatch: {relative}")
                    tmp.replace(target)
                    break
                except Exception:
                    if attempt == 3:
                        raise
                    time.sleep(2 ** attempt)
        print(f"Verified {relative}: {entry['size']:,} bytes", flush=True)
        return {"path": str(target.relative_to(ROOT)), "source_url": url,
                "bytes": entry["size"], "sha256": expected_hash, "verified": True}

    with ThreadPoolExecutor(max_workers=3) as pool:
        manifest["files"] = list(pool.map(download, files))
    espn_url = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/summary?event=401704628"
    espn = RAW / "espn_summary_401704628.json"
    espn.write_bytes(fetch(espn_url))
    json.loads(espn.read_bytes())
    manifest["espn"] = {"path": str(espn.relative_to(ROOT)), "source_url": espn_url,
                        "bytes": espn.stat().st_size, "sha256": sha256(espn)}
    manifest["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
    manifest_path.write_text(json.dumps(manifest, indent=2))
    print("Download complete; manifest saved.", flush=True)


if __name__ == "__main__":
    main()
