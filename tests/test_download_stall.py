#!/usr/bin/env python3
"""Smoke test for the stalled-download recovery of step 101 (WIKIDATA-CRAWLER-038).

No database, no Wikimedia: a local HTTP server serves a small fake dump and honours
Range requests. Pins:

- a connection that stays open with no data is cut by the read timeout, and the
  download resumes from the .part file (Range) and completes byte for byte;
- every stall that came after some progress resets the retry count, so a download
  with more stalls than max_retries still completes;
- a server that sends nothing at all still fails the step after the retries.

Run:  python tests/test_download_stall.py     (exit 0 = pass, 1 = fail)
"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
os.environ.pop("DB_HOST", None)
os.environ["IMPORT_BATCH_ID"] = "wikidata_full_test"
os.environ["WIKIDATA_DOWNLOAD_READ_TIMEOUT"] = "1"
os.environ["WIKIDATA_DOWNLOAD_RETRY_BASE"] = "0"

import wikidata_crawler as wc  # noqa: E402

PAYLOAD = bytes(range(256)) * 400  # 102,400 bytes
STEP = 4096

failures = 0


def check(condition: bool, message: str) -> None:
    global failures
    print(("ok   " if condition else "FAIL ") + message)
    if not condition:
        failures += 1


class Handler(BaseHTTPRequestHandler):
    # Each request sends at most `per_request` bytes, then holds the socket open in
    # silence (a stalled server). per_request = 0: nothing at all, ever.
    per_request = 25_000
    requests = 0

    def do_GET(self):  # noqa: N802
        type(self).requests += 1
        start = 0
        rng = self.headers.get("Range")
        if rng:
            start = int(rng.split("=", 1)[1].rstrip("-"))
        if start >= len(PAYLOAD):
            self.send_response(416)
            self.end_headers()
            return
        self.send_response(206 if rng else 200)
        self.send_header("Content-Length", str(len(PAYLOAD) - start))
        self.end_headers()
        end = min(len(PAYLOAD), start + self.per_request)
        for pos in range(start, end, STEP):
            self.wfile.write(PAYLOAD[pos:min(end, pos + STEP)])
            self.wfile.flush()
        if end < len(PAYLOAD):
            time.sleep(3)  # silence, longer than the 1 s read timeout

    def log_message(self, *args):
        pass


def run_download(tmp: Path, per_request: int, max_retries_hint: str) -> tuple[bool, Path]:
    Handler.per_request = per_request
    Handler.requests = 0
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    dump = tmp / f"dump-{max_retries_hint}.json.bz2"
    os.environ["DUMP_URL"] = f"http://127.0.0.1:{server.server_address[1]}/latest-all.json.bz2"
    os.environ["DUMP_FILE"] = str(dump)
    crawler = wc.WikidataCrawler(start_step=101)
    try:
        crawler._download_dump()
        ok = True
    except RuntimeError as exc:
        print(f"     ({exc})")
        ok = False
    finally:
        server.shutdown()
    return ok, dump


with tempfile.TemporaryDirectory() as name:
    tmp = Path(name)

    # 1. Stalls after 25,000 bytes on each connection: 5 connections, 4 stalls.
    ok, dump = run_download(tmp, 25_000, "stall")
    check(ok, "a stalled connection is cut and the download completes")
    check(dump.exists() and dump.read_bytes() == PAYLOAD, "the completed file matches byte for byte")
    check(not dump.with_name(dump.name + ".part").exists(), "the .part file is renamed")

    # 2. 1,000 bytes per connection: 103 connections, far more than max_retries (20),
    #    each with progress, so the count keeps resetting.
    ok, dump = run_download(tmp, 1_000, "many")
    check(ok and dump.read_bytes() == PAYLOAD, f"{Handler.requests} stalls with progress, still completes")

    # 3. Nothing ever arrives: fails after max_retries + 1 attempts.
    ok, dump = run_download(tmp, 0, "dead")
    check(not ok, "a server that sends nothing fails the step")
    check(Handler.requests == 21, f"it gave up after 21 attempts (saw {Handler.requests})")

print("PASS" if failures == 0 else f"{failures} FAILURE(S)")
sys.exit(1 if failures else 0)
