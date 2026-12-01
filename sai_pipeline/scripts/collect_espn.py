"""Collect ESPN NBA scoreboards and game summaries (play-by-play) into the bronze layer.

    python scripts/collect_espn.py --start 2024-10-22 --end 2025-06-23

Responses are cached as gzip JSON under data/raw/espn/. Re-running skips files that
already exist and parse, so an interrupted collection resumes where it stopped.
Failures are recorded in the collection manifest instead of aborting the run.
Only the Python standard library is used.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
import gzip
import json
from pathlib import Path
import random
import threading
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
ESPN = ROOT / "data/raw/espn"
SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard?dates={day}"
SUMMARY_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/summary?event={event}"
HEADERS = {"User-Agent": "Mozilla/5.0 (university big-data course project)", "Accept-Encoding": "gzip"}
# ESPN season types: 1 preseason, 2 regular season, 3 postseason, 5 play-in.
KEEP_SEASON_TYPES = {2, 3, 5}
_throttle = threading.Lock()
_last_request = [0.0]


def fetch(url: str, min_interval: float, attempts: int = 4) -> bytes:
    """Return the decoded response body, with a global rate limit and backoff."""
    for attempt in range(1, attempts + 1):
        with _throttle:
            wait = _last_request[0] + min_interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            _last_request[0] = time.monotonic()
        try:
            request = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(request, timeout=30) as response:
                body = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
            json.loads(body)  # must be valid JSON before it is cached
            return body
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ConnectionError) as error:
            if attempt == attempts:
                raise RuntimeError(f"{url}: {error}") from error
            time.sleep(2 ** attempt + random.random())
    raise AssertionError("unreachable")


def cached(path: Path) -> dict | None:
    try:
        return json.loads(gzip.decompress(path.read_bytes()))
    except (FileNotFoundError, OSError, EOFError, json.JSONDecodeError):
        return None


def store(path: Path, body: bytes) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_bytes(gzip.compress(body, compresslevel=6))
    temporary.replace(path)  # atomic rename: a crash never leaves a truncated cache file
    return json.loads(body)


def scoreboard(day: date, interval: float) -> dict:
    path = ESPN / "scoreboard" / f"{day:%Y%m%d}.json.gz"
    return cached(path) or store(path, fetch(SCOREBOARD_URL.format(day=f"{day:%Y%m%d}"), interval))


def summary(event_id: str, interval: float) -> tuple[str, str]:
    path = ESPN / "summaries" / f"{event_id}.json.gz"
    if cached(path) is not None:
        return event_id, "cached"
    store(path, fetch(SUMMARY_URL.format(event=event_id), interval))
    return event_id, "downloaded"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--min-interval", type=float, default=0.25, help="seconds between any two requests")
    parser.add_argument("--limit", type=int, help="only fetch the first N summaries (for testing)")
    args = parser.parse_args()
    started = datetime.now(timezone.utc)

    games, failures = {}, []
    day = args.start
    while day <= args.end:
        try:
            for event in scoreboard(day, args.min_interval).get("events", []):
                season_type = event.get("season", {}).get("type")
                status = event["competitions"][0]["status"]["type"]["name"]
                if season_type in KEEP_SEASON_TYPES and status == "STATUS_FINAL":
                    games[event["id"]] = {"event_id": event["id"], "scoreboard_day": f"{day:%Y-%m-%d}",
                                          "season_type": season_type}
        except RuntimeError as error:
            failures.append({"kind": "scoreboard", "day": f"{day:%Y-%m-%d}", "error": str(error)})
        day += timedelta(days=1)
    print(f"{len(games)} completed games on {(args.end - args.start).days + 1} scoreboard days", flush=True)

    targets = sorted(games)[: args.limit] if args.limit else sorted(games)
    outcomes = {"downloaded": 0, "cached": 0}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(summary, event_id, args.min_interval): event_id for event_id in targets}
        for done, future in enumerate(as_completed(futures), 1):
            try:
                outcomes[future.result()[1]] += 1
            except RuntimeError as error:
                failures.append({"kind": "summary", "event_id": futures[future], "error": str(error)})
            if done % 100 == 0:
                print(f"  summaries {done}/{len(targets)}", flush=True)

    manifest_path = ESPN / "collection_manifest.json"
    previous = json.loads(manifest_path.read_text()) if manifest_path.exists() else {"runs": []}
    previous["runs"].append({"started_utc": started.isoformat(), "finished_utc": datetime.now(timezone.utc).isoformat(),
        "start": f"{args.start}", "end": f"{args.end}", "completed_games": len(games),
        "summaries_requested": len(targets), **outcomes, "failures": failures,
        "source": "ESPN public site API (site.api.espn.com); retrospective, not a live feed"})
    manifest_path.write_text(json.dumps(previous, indent=2))
    print(json.dumps({"games": len(games), **outcomes, "failures": len(failures)}, indent=2))


if __name__ == "__main__":
    main()
