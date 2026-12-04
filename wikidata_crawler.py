from __future__ import annotations

import argparse
import os
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, List, Optional

import httpx
import pymysql.cursors
from dotenv import load_dotenv
from pymysql.constants import CLIENT

load_dotenv()

import citizenphil as cp
from build_v1_backfill_seed import build_seed as build_v1_backfill_seed, seed_enabled as v1_backfill_enabled, seed_path as v1_backfill_seed_path
from load_staging_jsonl import TABLE_SPECS, create_connection as create_staging_connection, load_table
from wikidata_dump_etl import WikidataDumpETL


PASS1_DIR = Path("/shared/pass1")
PASS2_DIR = Path("/shared/pass2")
ITEM_CACHE_DIR = Path("/shared/item_cache")
SHARED_DIR = Path("/shared")
BASE_DIR = Path(__file__).resolve().parent
DEFAULT_BULK_SQL_NAME = "03_bulk_load_from_staging_FULL.sql"
DEFAULT_MEDIA_RESOLVE_SQL_NAME = "07_resolve_media_resources.sql"
DEFAULT_CLEANUP_SQL_NAME = "08_cleanup_old_batches.sql"
# Chunk size for the step-115 staging prune. A whole previous batch is well over
# 100 M staging rows, so a single DELETE would build one enormous undo log on a
# step whose entire purpose is to give disk space back. Deleting in committed
# chunks keeps the transaction small and lets the step be killed and resumed.
STAGING_CLEANUP_CHUNK_SIZE = 50_000
# The seven entity tables step 114 prunes of rows the current dump no longer emits
# (WIKIDATA-CRAWLER-024), each paired with the staging table step 110 upserts it from.
ENTITY_PRUNE_TABLES = (
    ("T_WC_WIKIDATA_MOVIE", "STG_T_WC_WIKIDATA_MOVIE"),
    ("T_WC_WIKIDATA_SERIE", "STG_T_WC_WIKIDATA_SERIE"),
    ("T_WC_WIKIDATA_PERSON", "STG_T_WC_WIKIDATA_PERSON"),
    ("T_WC_WIKIDATA_ITEM", "STG_T_WC_WIKIDATA_ITEM"),
    ("T_WC_WIKIDATA_SEASON", "STG_T_WC_WIKIDATA_SEASON"),
    ("T_WC_WIKIDATA_EPISODE", "STG_T_WC_WIKIDATA_EPISODE"),
    ("T_WC_WIKIDATA_CHARACTER", "STG_T_WC_WIKIDATA_CHARACTER"),
)
# Refuse the entity prune when it would remove more than this share of a table.
# Measured 2026-10-17 on the first backlog (check-024): ITEM 4.5 %, SERIE 6.7 %, the
# others under 0.2 %. A run without the V1 backfill seed would orphan about 12.5 % of
# ITEM, a half-loaded staging table far more: both must fail loudly, not delete.
ENTITY_PRUNE_MAX_SHARE = 0.10
DEFAULT_LIVE_DB_SCHEMA_NAME = "apply_to_live_db.sql"
CRAWLER_PREFIX = "strwikidatacrawler"
# Written to the shared volume at the end of a successful run, and read from the
# host by backup-after-run.sh. See WikidataCrawler._write_success_sentinel.
SUCCESS_SENTINEL_NAME = "last_successful_run.json"
# Steps that stream the dump. Step 101 is what turns DUMP_FILE / DUMP_URL into
# resolved_dump_file, so resuming straight at one of these without it fails deep in
# the ETL on a bare `assert self.dump_file is not None` (met 2026-08-17 on a
# --start-step 106). Listed here so run() can resolve the source on demand, and only
# when one of these steps will actually execute: a resume at 108 or 110 needs no dump
# and must never trigger a 102 GB download.
DUMP_CONSUMING_STEPS = (102, 104, 106)
# WIKIDATA-CRAWLER-036, stop request. A file of this name on the shared volume asks the
# run to stop between two steps instead of being killed in the middle of one. Empty:
# stop once the step in progress has finished. A step code inside (for example 107):
# stop once that step has finished. The run reads it only between steps, removes it
# when it obeys, and removes a leftover one at launch, so a resume is never stopped by
# the request that stopped the previous run.
STOP_REQUEST_NAME = "STOP_AFTER_STEP"
# Written on the shared volume when a run stops on request, removed at the next launch.
# run-if-new-dump.sh reads it: while it is there, the hourly check launches nothing, so
# a newer dump cannot wipe the work files of a run that is waiting to be resumed.
STOPPED_MARKER_NAME = "stopped_run.json"


def stop_request_applies(content: Optional[str], finished_code: int) -> bool:
    """Whether a stop request holds once step `finished_code` has finished.

    `content` is the text of the request file, None when there is no file. An empty
    file, or one that does not hold a step code, asks to stop at the first boundary:
    an unreadable request is obeyed rather than ignored, since stopping is cheap at a
    boundary and a missed stop costs a day-long pass. A step code N asks to stop once
    step N has finished, so it holds from N onward.
    """
    if content is None:
        return False
    text = content.strip()
    if not text.isdigit():
        return True
    return finished_code >= int(text)


def read_stop_request(shared_dir: Path) -> Optional[str]:
    """Text of the stop request file, None when there is none (or it cannot be read)."""
    path = shared_dir / STOP_REQUEST_NAME
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return None
    except OSError as exc:
        print(f"run: WARNING could not read {path}: {exc}")
        return None


@dataclass(frozen=True)
class ProcessStep:
    code: int
    label: str
    handler: Callable[["WikidataCrawler"], None]


class ValidationError(RuntimeError):
    pass


def entity_prune_enabled() -> bool:
    """ENTITY_PRUNE=0 runs step 114 on the batch-scoped tables only, as before -024."""
    return os.environ.get("ENTITY_PRUNE", "1").strip().lower() not in ("0", "false", "no", "off")


def entity_prune_refusal(table: str, total: int, staged: int, orphans: int) -> Optional[str]:
    """Why the entity prune must not touch `table`, or None when it may.

    `staged` is the current batch's row count in the paired staging table, `orphans`
    the target rows with no staging row in that batch. Pure, so the smoke test can
    pin the guard without a database.
    """
    if staged <= 0:
        return f"{table}: the current batch has no staging rows, pruning would empty the table"
    if total > 0 and orphans / total > ENTITY_PRUNE_MAX_SHARE:
        return (f"{table}: {orphans} of {total} rows ({orphans / total:.1%}) are absent from the current "
                f"batch, above the {ENTITY_PRUNE_MAX_SHARE:.0%} ceiling")
    return None


class WikidataCrawler:
    def __init__(self, start_step: int = 101) -> None:
        self.processes_executed_desc = "List of processes executed in the Wikidata dump crawler"
        self.total_runtime_desc = "Total runtime of the Wikidata dump crawler"
        self.import_batch_id = self._require_env("IMPORT_BATCH_ID")
        self.start_step = start_step
        self.dump_url = os.environ.get("DUMP_URL", "").strip() or None
        dump_file_value = os.environ.get("DUMP_FILE", "").strip()
        self.dump_file = Path(dump_file_value) if dump_file_value else None
        self.resolved_dump_url: Optional[str] = None
        self.resolved_dump_file: Optional[Path] = None
        self.processes_executed = ""
        self.arrwikidatascope = OrderedDict([
            (101, "resolve dump source"),
            (102, "run ETL pass1"),
            (103, "validate ETL pass1"),
            (104, "run ETL pass2"),
            (105, "validate ETL pass2"),
            (106, "run ETL item_cache"),
            (107, "validate ETL item_cache"),
            (108, "load staging tables"),
            (109, "validate staging data"),
            (110, "bulk load target tables"),
            (111, "validate target tables"),
            (112, "resolve media resources"),
            (113, "validate media resources"),
            (114, "cleanup old import batches"),
            (115, "cleanup old staging batches"),
        ])
        self.steps = OrderedDict([
            (101, ProcessStep(101, self.arrwikidatascope[101], WikidataCrawler.step_resolve_dump_source)),
            (102, ProcessStep(102, self.arrwikidatascope[102], WikidataCrawler.step_run_pass1)),
            (103, ProcessStep(103, self.arrwikidatascope[103], WikidataCrawler.step_validate_pass1)),
            (104, ProcessStep(104, self.arrwikidatascope[104], WikidataCrawler.step_run_pass2)),
            (105, ProcessStep(105, self.arrwikidatascope[105], WikidataCrawler.step_validate_pass2)),
            (106, ProcessStep(106, self.arrwikidatascope[106], WikidataCrawler.step_run_item_cache)),
            (107, ProcessStep(107, self.arrwikidatascope[107], WikidataCrawler.step_validate_item_cache)),
            (108, ProcessStep(108, self.arrwikidatascope[108], WikidataCrawler.step_load_staging)),
            (109, ProcessStep(109, self.arrwikidatascope[109], WikidataCrawler.step_validate_staging)),
            (110, ProcessStep(110, self.arrwikidatascope[110], WikidataCrawler.step_bulk_load)),
            (111, ProcessStep(111, self.arrwikidatascope[111], WikidataCrawler.step_validate_targets)),
            (112, ProcessStep(112, self.arrwikidatascope[112], WikidataCrawler.step_resolve_media)),
            (113, ProcessStep(113, self.arrwikidatascope[113], WikidataCrawler.step_validate_media)),
            (114, ProcessStep(114, self.arrwikidatascope[114], WikidataCrawler.step_cleanup_old_batches)),
            (115, ProcessStep(115, self.arrwikidatascope[115], WikidataCrawler.step_cleanup_staging_batches)),
        ])

    def run(self) -> None:
        start_time = time.time()
        strnow = datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S")
        self._validate_start_step()
        self._set_previous_and_running_runtime()
        cp.f_setservervariable(f"{CRAWLER_PREFIX}startdatetime", strnow, "Date and time of the last start of the Wikidata dump crawler", 0)
        previous_processes = cp.f_getservervariable(f"{CRAWLER_PREFIX}processesexecuted", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}processesexecutedprevious", previous_processes, self.processes_executed_desc + " (previous execution)", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}processesexecuted", self.processes_executed, self.processes_executed_desc, 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}startstep", str(self.start_step), "First workflow step executed by the Wikidata dump crawler", 0)

        self._clear_stop_files()
        stopped_after: Optional[int] = None
        try:
            # A resume that skips step 101 but replays a dump-streaming step still
            # needs the dump resolved. Run 101 for real rather than resolving on the
            # side, so processesexecuted and step101status tell the truth about what
            # happened. It costs nothing when the file is already on disk: step 101
            # only downloads when DUMP_FILE is absent.
            if self.start_step > 101 and any(code >= self.start_step for code in DUMP_CONSUMING_STEPS):
                self._run_step(101, self.steps[101])

            previous_code: Optional[int] = None
            for code, step in self.steps.items():
                if code < self.start_step:
                    continue
                # Between two steps, never before the first one of this launch: a
                # resume has just removed any leftover request.
                if previous_code is not None and stop_request_applies(read_stop_request(SHARED_DIR), previous_code):
                    stopped_after = previous_code
                    self._mark_stopped(previous_code, code, start_time)
                    break
                self._run_step(code, step)
                previous_code = code
        except Exception as exc:
            self._mark_failure(exc, start_time)
            raise
        if stopped_after is None:
            duration = cp.convert_seconds_to_duration(int(time.time() - start_time))
            cp.f_setservervariable(f"{CRAWLER_PREFIX}totalruntime", duration, self.total_runtime_desc, 0)
            cp.f_setservervariable(f"{CRAWLER_PREFIX}status", "SUCCESS", "Overall status of the Wikidata dump crawler", 0)
            cp.f_setservervariable(f"{CRAWLER_PREFIX}enddatetime", datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S"), "Date and time of the last successful end of the Wikidata dump crawler", 0)
            self._write_success_sentinel(duration)

    def _run_step(self, code: int, step: ProcessStep) -> None:
        current_process = f"{code}: {step.label}"
        self.processes_executed += f"{code}, "
        cp.f_setservervariable(f"{CRAWLER_PREFIX}processesexecuted", self.processes_executed, self.processes_executed_desc, 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}currentprocess", current_process, "Current process in the Wikidata dump crawler", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}status", "RUNNING", "Overall status of the Wikidata dump crawler", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}step{code}status", "RUNNING", f"Status of step {code}: {step.label}", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}step{code}startedat", datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S"), f"Start time of step {code}: {step.label}", 0)
        print(current_process)
        step.handler(self)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}step{code}status", "SUCCESS", f"Status of step {code}: {step.label}", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}step{code}finishedat", datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S"), f"End time of step {code}: {step.label}", 0)

    def _clear_stop_files(self) -> None:
        """At launch, remove a leftover stop request and the marker of a stopped run."""
        for name in (STOP_REQUEST_NAME, STOPPED_MARKER_NAME):
            path = SHARED_DIR / name
            try:
                path.unlink()
                print(f"run: removed leftover {path}")
            except FileNotFoundError:
                pass
            except OSError as exc:
                print(f"run: WARNING could not remove {path}: {exc}")

    def _mark_stopped(self, finished_code: int, next_code: int, start_time: float) -> None:
        """Record a stop on request between two steps (WIKIDATA-CRAWLER-036).

        Not a success: no sentinel, so no backup and no purge of the work files. Not a
        failure either: the process exits 0, so the hourly check sends no alert. The
        marker left on the shared volume keeps that check from launching a new run.
        """
        import json
        strnow = datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S")
        duration = cp.convert_seconds_to_duration(int(time.time() - start_time))
        resume = f"./wikidata-crawler.sh --start-step {next_code}"
        cp.f_setservervariable(f"{CRAWLER_PREFIX}totalruntime", duration, self.total_runtime_desc, 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}status", "STOPPED", "Overall status of the Wikidata dump crawler", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}currentprocess", f"stopped on request after step {finished_code}, resume at {next_code}", "Current process in the Wikidata dump crawler", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}stoppedafterstep", str(finished_code), "Last step finished before the Wikidata dump crawler stopped on request", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}resumestep", str(next_code), "Step to resume the Wikidata dump crawler from after a stop on request", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}enddatetime", strnow, "Date and time of the last stop on request of the Wikidata dump crawler", 0)
        payload = {
            "status": "STOPPED",
            "import_batch_id": self.import_batch_id,
            "stopped_after_step": finished_code,
            "resume_step": next_code,
            "stopped_at": strnow,
        }
        try:
            (SHARED_DIR / STOPPED_MARKER_NAME).write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
        except OSError as exc:
            print(f"run: WARNING could not write {SHARED_DIR / STOPPED_MARKER_NAME}: {exc}")
        try:
            (SHARED_DIR / STOP_REQUEST_NAME).unlink()
        except OSError:
            pass
        print(f"run: stop requested ({SHARED_DIR / STOP_REQUEST_NAME}), stopped after step {finished_code}: {self.arrwikidatascope[finished_code]}")
        print(f"run: nothing is lost. Resume with the same IMPORT_BATCH_ID: {resume}")

    def _write_success_sentinel(self, duration: str) -> None:
        """Leave, on the shared volume, the one fact the HOST needs after a run.

        The container is `--rm`, so once it exits nothing on the host says whether
        the run succeeded, short of querying the database. `/shared` is the only
        thing the two sides have in common, so a successful run drops a one-line
        JSON file there and `backup-after-run.sh` reads it to decide whether a
        database backup is due. Keyed on IMPORT_BATCH_ID, so one run gets one
        backup however many times the host script is invoked afterwards.

        Never fatal. The pipeline's work is done and committed by the time this
        runs; failing the whole run over an unwritable sentinel would misreport a
        good run as a bad one. The failure is printed and recorded instead, which
        is what a missing backup would otherwise be diagnosed from.
        """
        import json
        payload = {
            "status": "SUCCESS",
            "import_batch_id": self.import_batch_id,
            "start_step": self.start_step,
            "steps_executed": self.processes_executed.strip().rstrip(","),
            "total_runtime": duration,
            "finished_at": datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S"),
        }
        path = SHARED_DIR / SUCCESS_SENTINEL_NAME
        try:
            # Single line on purpose: the host script reads it with sed, not jq,
            # which is not guaranteed to be installed on the VPS.
            path.write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
            print(f"run: wrote {path}")
        except OSError as exc:
            print(f"run: WARNING could not write {path}: {exc}")
            cp.f_setservervariable(
                f"{CRAWLER_PREFIX}sentinelerror",
                str(exc),
                "Last error raised while writing the run-success sentinel file on the shared volume",
                0,
            )

    def _mark_failure(self, exc: Exception, start_time: float) -> None:
        duration = cp.convert_seconds_to_duration(int(time.time() - start_time))
        cp.f_setservervariable(f"{CRAWLER_PREFIX}totalruntime", duration, self.total_runtime_desc, 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}status", "FAILURE", "Overall status of the Wikidata dump crawler", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}lasterror", str(exc), "Last error raised by the Wikidata dump crawler", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}enddatetime", datetime.now(cp.paris_tz).strftime("%Y-%m-%d %H:%M:%S"), "Date and time of the last failed end of the Wikidata dump crawler", 0)

    def _set_previous_and_running_runtime(self) -> None:
        previous = cp.f_getservervariable(f"{CRAWLER_PREFIX}totalruntime", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}totalruntimeprevious", previous, self.total_runtime_desc + " (previous execution)", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}totalruntime", "RUNNING", self.total_runtime_desc, 0)

    def _validate_start_step(self) -> None:
        if self.start_step not in self.steps:
            valid_steps = ", ".join(str(code) for code in self.steps)
            raise ValidationError(f"Invalid start step {self.start_step}. Valid values: {valid_steps}")

    def _require_env(self, name: str) -> str:
        value = os.environ.get(name, "").strip()
        if not value:
            raise RuntimeError(f"Missing required environment variable: {name}")
        return value

    def _download_dump(self) -> None:
        # Wikimedia rejects default library User-Agents with 403, so send the
        # descriptive one their policy requires — the same header the ETL passes
        # use (see wikidata_dump_etl.py).
        user_agent = os.environ.get("WIKIMEDIA_USER_AGENT", "").strip() or "python-httpx"
        # Read timeout = the longest wait for a single byte from the socket, not for
        # a whole 8 MB chunk. It was None until 1.1.48 (WIKIDATA-CRAWLER-038): on
        # 2026-12-02 the connection stayed open with no data from 14:45, 40 GB in,
        # and step 101 hung 50 h until a manual docker stop. A slow server still
        # trickles bytes; 300 s of total silence is a dead connection. The retry
        # below then resumes from the .part file with a Range request.
        read_timeout = float(os.environ.get("WIKIDATA_DOWNLOAD_READ_TIMEOUT", "").strip() or 300)
        timeout = httpx.Timeout(connect=30.0, read=read_timeout, write=None, pool=30.0)
        # Retries count consecutive failures WITHOUT progress: an attempt that added
        # bytes resets the count, so a long download with a few stalls never runs
        # out of retries, while a server that gives nothing still fails the step.
        max_retries = 20
        retry_base = float(os.environ.get("WIKIDATA_DOWNLOAD_RETRY_BASE", "").strip() or 10)
        progress_every = 10 * 1024 ** 3

        self.dump_file.parent.mkdir(parents=True, exist_ok=True)
        # Download to a .part file and rename on success, so an interrupted run
        # never leaves a truncated file that later runs would mistake for a
        # complete cached dump.
        partial = self.dump_file.with_name(self.dump_file.name + ".part")
        print(f"101: downloading {self.dump_url}")
        print(f"101: User-Agent: {user_agent}")
        print(f"101: read timeout {read_timeout:.0f}s (no byte for that long = stalled, resume)")

        failures = 0
        previous_size = -1
        while True:
            downloaded = partial.stat().st_size if partial.exists() else 0
            if previous_size >= 0:
                if downloaded > previous_size:
                    failures = 0
                failures += 1
                if failures > max_retries:
                    break
                wait = min(120, retry_base * (2 ** (failures - 1)))
                print(f"101: retry {failures}/{max_retries} in {wait:.0f}s (resuming at {downloaded:,} bytes)")
                time.sleep(wait)
            previous_size = downloaded

            headers = {"User-Agent": user_agent}
            if downloaded:
                headers["Range"] = f"bytes={downloaded}-"

            try:
                with httpx.stream("GET", self.dump_url, timeout=timeout, follow_redirects=True, headers=headers) as response:
                    if downloaded and response.status_code == 200:
                        # Server ignored the Range request — restart from zero.
                        print("101: server ignored Range header, restarting download from byte 0")
                        downloaded = 0
                    response.raise_for_status()
                    with partial.open("ab" if downloaded else "wb") as fh:
                        size = downloaded
                        next_report = (size // progress_every + 1) * progress_every
                        # No chunk_size: httpx would hold up to 8 MB in memory until
                        # the chunk is full, and a stall would drop that tail instead
                        # of leaving it in the .part file. The file object buffers writes.
                        for chunk in response.iter_bytes():
                            fh.write(chunk)
                            size += len(chunk)
                            if size >= next_report:
                                # Lets the run log tell a live download from a stalled one.
                                print(f"101: {size / 1024 ** 3:.0f} GB downloaded at {datetime.now(cp.paris_tz):%Y-%m-%d %H:%M}")
                                next_report += progress_every
                partial.replace(self.dump_file)
                print(f"101: download complete ({self.dump_file.stat().st_size:,} bytes)")
                return
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                if status == 416:
                    # Requested range beyond EOF: the partial file is already complete.
                    partial.replace(self.dump_file)
                    print(f"101: download already complete ({self.dump_file.stat().st_size:,} bytes)")
                    return
                if status < 500:
                    # 403/404 and friends will not fix themselves — fail fast.
                    raise
                print(f"101: HTTP {status} from the dump server, will retry")
            except httpx.ReadTimeout:
                print(f"101: stalled, no data for {read_timeout:.0f}s, will resume")
            except (httpx.HTTPError, OSError) as exc:
                print(f"101: download interrupted ({exc}), will retry")

        raise RuntimeError(f"Dump download failed after {max_retries} retries without progress: {self.dump_url}")

    def step_resolve_dump_source(self) -> None:
        if self.dump_file and self.dump_url:
            if self.dump_file.exists():
                self.resolved_dump_file = self.dump_file
                self.resolved_dump_url = None
            else:
                self._download_dump()
                self.resolved_dump_file = self.dump_file
                self.resolved_dump_url = None
        elif self.dump_file:
            if not self.dump_file.exists():
                raise ValidationError(f"DUMP_FILE does not exist: {self.dump_file}")
            self.resolved_dump_file = self.dump_file
            self.resolved_dump_url = None
        elif self.dump_url:
            self.resolved_dump_url = self.dump_url
            self.resolved_dump_file = None
        else:
            raise ValidationError("Set DUMP_URL and/or DUMP_FILE in the environment.")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}resolveddumpsource", str(self.resolved_dump_file or self.resolved_dump_url), "Resolved dump source used by the Wikidata dump crawler", 0)
        self._record_dump_identity()

    def _record_dump_identity(self) -> None:
        """Record the size of the dump actually processed, so a later run can tell
        whether Wikimedia has published a new one.

        Wikidata's weekly `latest-all.json.bz2` is only refreshed when the whole
        generation finishes, which takes about four days after the cycle date. A run
        launched too early re-downloads the PREVIOUS dump under a new batch id and
        re-ingests data it already has: that happened on 2026-08-03, and it cost
        3 days 18 hours for nothing (identical entity and statement counts, byte for
        byte). The size is the cheapest reliable discriminator: two consecutive dumps
        differ by hundreds of megabytes. check_new_dump.py compares it to what the
        server offers today.
        """
        try:
            if self.resolved_dump_file and self.resolved_dump_file.exists():
                size = self.resolved_dump_file.stat().st_size
                cp.f_setservervariable(f"{CRAWLER_PREFIX}dumpsize", str(size),
                                       "Byte size of the dump file processed by the last run", 0)
                mtime = datetime.fromtimestamp(self.resolved_dump_file.stat().st_mtime, cp.paris_tz)
                cp.f_setservervariable(f"{CRAWLER_PREFIX}dumpfiledate", mtime.strftime("%Y-%m-%d %H:%M:%S"),
                                       "Local timestamp of the dump file processed by the last run", 0)
        except Exception as exc:  # never let bookkeeping break the run
            print(f"Could not record dump identity: {exc}")

    def step_run_pass1(self) -> None:
        self._run_pass(
            pass_name="pass1",
            out_dir=PASS1_DIR,
            class_roots_json=None,
            core_entity_ids_path=None,
            referenced_item_ids_path=None,
            candidate_person_ids_path=None,
            referenced_person_ids_path=None,
        )

    def step_validate_pass1(self) -> None:
        summary = self._validate_summary(PASS1_DIR, "pass1")
        self._require_file(PASS1_DIR / "class_roots.jsonl")
        self._require_file(PASS1_DIR / "core_entity_ids.txt")
        self._require_file(PASS1_DIR / "candidate_person_ids.txt")
        if summary["parse_errors"] != 0:
            raise ValidationError("pass1 has parse errors")
        if summary["movies_detected"] <= 0 and summary["series_detected"] <= 0 and summary["persons_detected"] <= 0:
            raise ValidationError("pass1 detected no core entities")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}pass1entities", str(summary["entities_seen"]), "Entities seen during ETL pass1", 0)

    def step_run_pass2(self) -> None:
        self._run_pass(
            pass_name="pass2",
            out_dir=PASS2_DIR,
            class_roots_json=PASS1_DIR / "class_roots.jsonl",
            core_entity_ids_path=PASS1_DIR / "core_entity_ids.txt",
            referenced_item_ids_path=None,
            candidate_person_ids_path=PASS1_DIR / "candidate_person_ids.txt",
            referenced_person_ids_path=None,
        )

    def step_validate_pass2(self) -> None:
        summary = self._validate_summary(PASS2_DIR, "pass2")
        self._require_file(PASS2_DIR / "referenced_item_ids.txt")
        self._require_file(PASS2_DIR / "referenced_person_ids.txt")
        self._require_file(PASS2_DIR / "T_WC_WIKIDATA_STATEMENT.jsonl")
        if summary["parse_errors"] != 0:
            raise ValidationError("pass2 has parse errors")
        if summary["statements_emitted"] <= 0:
            raise ValidationError("pass2 emitted no statements")
        if summary["movies_detected"] <= 0 and summary["series_detected"] <= 0 and summary["persons_detected"] <= 0:
            raise ValidationError("pass2 emitted no in-scope entities")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}pass2statements", str(summary["statements_emitted"]), "Statements emitted during ETL pass2", 0)

    def step_run_item_cache(self) -> None:
        extra_item_ids_path = self._build_v1_backfill_seed()
        self._run_pass(
            pass_name="item_cache",
            out_dir=ITEM_CACHE_DIR,
            class_roots_json=None,
            # pass1 now produces the authoritative core set (it classifies its P31 sidecar
            # with the complete subclass graph), so item_cache excludes the correct entities.
            core_entity_ids_path=PASS1_DIR / "core_entity_ids.txt",
            referenced_item_ids_path=PASS2_DIR / "referenced_item_ids.txt",
            candidate_person_ids_path=None,
            referenced_person_ids_path=PASS2_DIR / "referenced_person_ids.txt",
            extra_item_ids_path=extra_item_ids_path,
        )

    def _build_v1_backfill_seed(self) -> Optional[Path]:
        """WIKIDATA-CRAWLER-023. Rebuild the V1 backfill seed from the database, right
        before the pass that consumes it.

        Rebuilt every run, and that is the design rather than an accident. The seed
        cannot be a file kept between runs: run-if-new-dump.sh empties /shared at every
        launch. The durable store is the V1 table itself, frozen, read in seconds.

        It is also why the seed query is anchored on V1 ALONE and never on the difference
        "in V1, absent from V2". That difference self-erases: after one successful import
        it returns zero, the seed empties, these items leave the filter, and step 114
        deletes their facts the week after, all under a run reporting SUCCESS. The
        difference measures, the V1 anchor seeds. See build_v1_backfill_seed.py.

        Failures are loud on purpose: a 23 h pass that quietly runs without its extension
        would look exactly like a successful run and cost a week.
        """
        if not v1_backfill_enabled():
            print("106: V1 backfill seed disabled (V1_BACKFILL_SEED=0), item_cache runs on pass2 references only")
            cp.f_setservervariable(f"{CRAWLER_PREFIX}v1backfillseeded", "0",
                                   "Item ids seeded from V1 into the item_cache filter (WIKIDATA-CRAWLER-023)", 0)
            return None
        provenance = build_v1_backfill_seed(SHARED_DIR, batch_id=self.import_batch_id)
        print(f"106: V1 backfill seed: {provenance['ids_seeded']} item ids -> {provenance['seed_file']}")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}v1backfillseeded", str(provenance["ids_seeded"]),
                               "Item ids seeded from V1 into the item_cache filter (WIKIDATA-CRAWLER-023)", 0)
        return v1_backfill_seed_path(SHARED_DIR)

    def step_validate_item_cache(self) -> None:
        summary = self._validate_summary(ITEM_CACHE_DIR, "item_cache")
        self._require_file(ITEM_CACHE_DIR / "run_summary.json")
        if summary["parse_errors"] != 0:
            raise ValidationError("item_cache has parse errors")
        if not (ITEM_CACHE_DIR / "T_WC_WIKIDATA_ITEM.jsonl").exists() and not (ITEM_CACHE_DIR / "T_WC_WIKIDATA_PERSON.jsonl").exists():
            raise ValidationError("item_cache produced neither item nor person outputs")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}itemcacheentities", str(summary["entities_seen"]), "Entities seen during ETL item_cache", 0)
        self._report_v1_backfill(summary)

    def _report_v1_backfill(self, summary: Dict[str, int]) -> None:
        """Ventilate the V1 backfill seed against what the dump actually yielded.

        Four outcomes, and three of them are floors rather than faults:
          * emitted        -> a T_WC_WIKIDATA_ITEM row, which is what closes the V1 fallback;
          * diverted       -> the entity is a referenced person, so it went to PERSON;
          * skipped (core) -> the entity is a core movie/serie/person, which item_cache
            refuses to write to ITEM, and f_getwikidatalabel reads ITEM only
            (TMDB-MOVIE-PREPROCESS-036), so those keep falling back to V1 whatever we seed;
          * missing        -> the dump holds no such entity: deleted or redirected in
            Wikidata since a SPARQL crawler recorded it, years ago for some.

        The last three are the floor WIKIDATA-CRAWLER-022 has to act as a residual loss.
        Measured here on the real dump instead of guessed.
        """
        seeded = int(summary.get("extra_item_ids_seeded", 0) or 0)
        if seeded <= 0:
            return
        emitted = int(summary.get("extra_items_emitted", 0) or 0)
        diverted = int(summary.get("extra_items_diverted_to_person", 0) or 0)
        skipped_core = int(summary.get("extra_items_skipped_core", 0) or 0)
        missing = seeded - emitted - diverted - skipped_core
        print(
            f"107: V1 backfill ventilation on {seeded} seeded ids: "
            f"{emitted} cached as items, {diverted} diverted to persons, "
            f"{skipped_core} skipped as core entities, {missing} absent from the dump"
        )
        for name, value, desc in (
            ("v1backfillemitted", emitted, "Seeded V1 item ids that item_cache wrote to T_WC_WIKIDATA_ITEM (WIKIDATA-CRAWLER-023)"),
            ("v1backfilldiverted", diverted, "Seeded V1 item ids written to T_WC_WIKIDATA_PERSON instead (WIKIDATA-CRAWLER-023)"),
            ("v1backfillskippedcore", skipped_core, "Seeded V1 item ids refused because the entity is a core entity (WIKIDATA-CRAWLER-023)"),
            ("v1backfillmissing", missing, "Seeded V1 item ids absent from the dump: deleted or redirected in Wikidata (WIKIDATA-CRAWLER-023)"),
        ):
            cp.f_setservervariable(f"{CRAWLER_PREFIX}{name}", str(value), desc, 0)

    def step_load_staging(self) -> None:
        # Idempotently bring the live DB up to date (new SEASON/EPISODE/CHARACTER
        # tables) before touching staging. CREATE TABLE IF NOT EXISTS, so it is a
        # no-op once the tables exist.
        self._apply_live_db_schema()
        total_rows = 0
        connection = create_staging_connection()
        try:
            staging_tables = sorted({spec.table_name for spec in TABLE_SPECS})
            with connection.cursor() as cursor:
                for table_name in staging_tables:
                    cursor.execute(
                        f"DELETE FROM {table_name} WHERE IMPORT_BATCH_ID = %s",
                        (self.import_batch_id,),
                    )
                    connection.commit()
            for spec in TABLE_SPECS:
                total_rows += load_table(
                    connection=connection,
                    spec=spec,
                    shared_dir=SHARED_DIR,
                    import_batch_id=self.import_batch_id,
                    skip_missing=True,
                )
        finally:
            connection.close()
        if total_rows <= 0:
            raise ValidationError("Staging loader inserted no rows")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}stagingrowsloaded", str(total_rows), "Total rows loaded into staging tables", 0)

    def step_validate_staging(self) -> None:
        expected_tables = [
            "STG_T_WC_WIKIDATA_PROPERTY_METADATA",
            "STG_T_WC_WIKIDATA_MOVIE",
            "STG_T_WC_WIKIDATA_SERIE",
            "STG_T_WC_WIKIDATA_PERSON",
            "STG_T_WC_WIKIDATA_ITEM",
            "STG_T_WC_WIKIDATA_SEASON",
            "STG_T_WC_WIKIDATA_EPISODE",
            "STG_T_WC_WIKIDATA_CHARACTER",
            "STG_T_WC_WIKIDATA_STATEMENT",
            "STG_T_WC_WIKIDATA_ITEM_VALUE",
            "STG_T_WC_WIKIDATA_STRING_VALUE",
            "STG_T_WC_WIKIDATA_EXTERNAL_ID_VALUE",
            "STG_T_WC_WIKIDATA_MEDIA_VALUE",
            "STG_T_WC_WIKIDATA_TIME_VALUE",
            "STG_T_WC_WIKIDATA_QUANTITY_VALUE",
            "STG_T_WC_WIKIDATA_COORDINATE_VALUE",  # WIKIDATA-CRAWLER-028
            "STG_T_WC_WIKIDATA_STATEMENT_QUALIFIER",
            "STG_T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE",
            "STG_T_WC_WIKIDATA_QUALIFIER_STRING_VALUE",
            "STG_T_WC_WIKIDATA_QUALIFIER_EXTERNAL_ID_VALUE",
            "STG_T_WC_WIKIDATA_QUALIFIER_MEDIA_VALUE",
            "STG_T_WC_WIKIDATA_QUALIFIER_TIME_VALUE",
            "STG_T_WC_WIKIDATA_QUALIFIER_QUANTITY_VALUE",
            "STG_T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE",
        ]
        counts = self._count_rows_by_batch(expected_tables)
        if counts["STG_T_WC_WIKIDATA_STATEMENT"] <= 0:
            raise ValidationError("No staged statements found for the import batch id")
        null_count = self._fetch_scalar(
            "SELECT COUNT(*) FROM STG_T_WC_WIKIDATA_STATEMENT WHERE IMPORT_BATCH_ID IS NULL"
        )
        if int(null_count) > 0:
            raise ValidationError("Some staged statements still have NULL IMPORT_BATCH_ID")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}stagingstatementrows", str(counts["STG_T_WC_WIKIDATA_STATEMENT"]), "Statement rows available in staging for the import batch id", 0)

    def step_bulk_load(self) -> None:
        # Also applied here so a run started at --start-step 110 still gets the
        # new target tables. Idempotent (CREATE TABLE IF NOT EXISTS).
        self._apply_live_db_schema()
        sql_path = self._resolve_bulk_sql_path()
        sql_text = sql_path.read_text(encoding="utf-8")
        sql_text = sql_text.replace("SET NAMES utf8mb4;", "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;")
        sql_text = sql_text.replace(
            "SET @IMPORT_BATCH_ID = 'BATCH_20260309_001';",
            f"SET @IMPORT_BATCH_ID = CONVERT('{self.import_batch_id}' USING utf8mb4) COLLATE utf8mb4_unicode_ci;",
        )
        sql_text = re.sub(
            r"(?<!COLLATE )IMPORT_BATCH_ID\s*=\s*@IMPORT_BATCH_ID",
            "IMPORT_BATCH_ID COLLATE utf8mb4_unicode_ci = @IMPORT_BATCH_ID COLLATE utf8mb4_unicode_ci",
            sql_text,
        )
        statements = self._split_sql_statements(sql_text)
        connection = self._create_multi_statement_connection()
        try:
            with connection.cursor() as cursor:
                # Session-scoped load accelerators: they apply ONLY to this loader
                # connection (no effect on other databases/scripts) and reset when it
                # closes. Safe because the staged data is unique and FK-clean by
                # construction and is fully reproducible from the dump.
                #   - sql_log_bin=0       : skip binary-logging every inserted row
                #   - unique_checks=0     : skip per-row secondary-unique-index probes
                #   - foreign_key_checks=0: skip per-row FK validation
                # Must run before the first INSERT (sql_log_bin requires no open txn).
                # sql_log_bin=0 needs the BINLOG ADMIN / SUPER privilege (error 1227).
                # It is only a load accelerator, not a correctness requirement, so it
                # is best-effort: if the DB user lacks the privilege, skip it and keep
                # loading (binary logging stays on, the load is just slower).
                for pragma in (
                    "SET SESSION sql_log_bin = 0",
                    "SET SESSION unique_checks = 0",
                    "SET SESSION foreign_key_checks = 0",
                ):
                    try:
                        cursor.execute(pragma)
                    except pymysql.err.MySQLError as exc:
                        code = exc.args[0] if exc.args else None
                        if pragma.endswith("sql_log_bin = 0") and code == 1227:
                            cp.f_setservervariable(
                                f"{CRAWLER_PREFIX}bulkloadsqllogbin",
                                "skipped: missing BINLOG ADMIN privilege (1227)",
                                "Whether the bulk load could disable sql_log_bin for speed",
                                0,
                            )
                            continue
                        raise
                for index, statement in enumerate(statements, start=1):
                    normalized = statement.strip().upper()
                    if normalized in ("START TRANSACTION", "COMMIT"):
                        continue
                    cursor.execute(statement)
                    connection.commit()
                    cp.f_setservervariable(
                        f"{CRAWLER_PREFIX}bulkloadlaststatement",
                        str(index),
                        "Last successfully committed statement index in the bulk-load process",
                        0,
                    )
        finally:
            connection.close()
        cp.f_setservervariable(f"{CRAWLER_PREFIX}bulkloadbatchid", self.import_batch_id, "Last import batch id used for bulk load into target tables", 0)

    def step_validate_targets(self) -> None:
        final_tables = [
            "T_WC_WIKIDATA_PROPERTY_METADATA",
            "T_WC_WIKIDATA_MOVIE",
            "T_WC_WIKIDATA_SERIE",
            "T_WC_WIKIDATA_PERSON",
            "T_WC_WIKIDATA_ITEM",
            "T_WC_WIKIDATA_SEASON",
            "T_WC_WIKIDATA_EPISODE",
            "T_WC_WIKIDATA_CHARACTER",
            "T_WC_WIKIDATA_STATEMENT",
            "T_WC_WIKIDATA_ITEM_VALUE",
            "T_WC_WIKIDATA_STRING_VALUE",
            "T_WC_WIKIDATA_EXTERNAL_ID_VALUE",
            "T_WC_WIKIDATA_MEDIA_VALUE",
            "T_WC_WIKIDATA_TIME_VALUE",
            "T_WC_WIKIDATA_QUANTITY_VALUE",
            "T_WC_WIKIDATA_COORDINATE_VALUE",  # WIKIDATA-CRAWLER-028
            "T_WC_WIKIDATA_STATEMENT_QUALIFIER",
            "T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE",
            "T_WC_WIKIDATA_QUALIFIER_STRING_VALUE",
            "T_WC_WIKIDATA_QUALIFIER_EXTERNAL_ID_VALUE",
            "T_WC_WIKIDATA_QUALIFIER_MEDIA_VALUE",
            "T_WC_WIKIDATA_QUALIFIER_TIME_VALUE",
            "T_WC_WIKIDATA_QUALIFIER_QUANTITY_VALUE",
            "T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE",
        ]
        counts = self._count_rows(final_tables)
        if counts["T_WC_WIKIDATA_STATEMENT"] <= 0:
            raise ValidationError("Target statement table is empty after bulk load")
        loaded_status_count = self._fetch_scalar(
            "SELECT COUNT(*) FROM STG_T_WC_WIKIDATA_STATEMENT WHERE IMPORT_BATCH_ID = %s AND ROW_STATUS = 'LOADED'",
            (self.import_batch_id,),
        )
        if int(loaded_status_count) <= 0:
            raise ValidationError("No staging statements were marked as LOADED for the import batch id")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}targetstatementrows", str(counts["T_WC_WIKIDATA_STATEMENT"]), "Current row count in T_WC_WIKIDATA_STATEMENT", 0)

    def step_resolve_media(self) -> None:
        sql_path = self._resolve_media_sql_path()
        sql_text = sql_path.read_text(encoding="utf-8")
        sql_text = sql_text.replace("SET NAMES utf8mb4;", "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;")
        sql_text = sql_text.replace(
            "SET @IMPORT_BATCH_ID = 'BATCH_20260309_001';",
            f"SET @IMPORT_BATCH_ID = CONVERT('{self.import_batch_id}' USING utf8mb4) COLLATE utf8mb4_unicode_ci;",
        )
        statements = self._split_sql_statements(sql_text)
        connection = self._create_multi_statement_connection()
        try:
            with connection.cursor() as cursor:
                for index, statement in enumerate(statements, start=1):
                    normalized = statement.strip().upper()
                    if normalized in ("START TRANSACTION", "COMMIT"):
                        continue
                    cursor.execute(statement)
                    connection.commit()
                    cp.f_setservervariable(
                        f"{CRAWLER_PREFIX}mediaresolvelaststatement",
                        str(index),
                        "Last successfully committed statement index in the media-resolution process",
                        0,
                    )
        finally:
            connection.close()
        cp.f_setservervariable(f"{CRAWLER_PREFIX}mediaresolvebatchid", self.import_batch_id, "Last import batch id used by step 112 (media resolution)", 0)

    def step_validate_media(self) -> None:
        media_tables = [
            "T_WC_WIKIDATA_MEDIA_RESOURCE",
            "T_WC_WIKIDATA_MEDIA_RESOURCE_URL",
        ]
        counts = self._count_rows(media_tables)
        if counts["T_WC_WIKIDATA_MEDIA_RESOURCE"] <= 0:
            raise ValidationError(
                "T_WC_WIKIDATA_MEDIA_RESOURCE is empty after step 112. "
                "Check whether MOVIE/SERIE/PERSON entities have any P10/P18/P1651/P724 statements."
            )
        if counts["T_WC_WIKIDATA_MEDIA_RESOURCE_URL"] <= 0:
            raise ValidationError("T_WC_WIKIDATA_MEDIA_RESOURCE_URL is empty after step 112")
        per_platform = self._fetch_rows(
            "SELECT SOURCE_PLATFORM, COUNT(*) AS CNT FROM T_WC_WIKIDATA_MEDIA_RESOURCE WHERE DELETED = 0 GROUP BY SOURCE_PLATFORM"
        )
        platform_counts = {row["SOURCE_PLATFORM"]: int(row["CNT"]) for row in per_platform}
        cp.f_setservervariable(f"{CRAWLER_PREFIX}mediaresourcerows", str(counts["T_WC_WIKIDATA_MEDIA_RESOURCE"]), "Current row count in T_WC_WIKIDATA_MEDIA_RESOURCE", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}mediaresourceurlrows", str(counts["T_WC_WIKIDATA_MEDIA_RESOURCE_URL"]), "Current row count in T_WC_WIKIDATA_MEDIA_RESOURCE_URL", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}mediaresourcecommons", str(platform_counts.get("commons", 0)), "Current Commons resource count", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}mediaresourceyoutube", str(platform_counts.get("youtube", 0)), "Current YouTube resource count", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}mediaresourcearchive", str(platform_counts.get("internet_archive", 0)), "Current Internet Archive resource count", 0)

    def step_cleanup_old_batches(self) -> None:
        # Prune rows left behind by PREVIOUS runs: every target row whose
        # IMPORT_BATCH_ID is strictly older than the current batch. The bulk load
        # only ever upserts the current batch, so statements that fell out of
        # scope (entity reclassified, claim deleted/edited) keep their old batch
        # id forever. This step removes those stale orphans so the live tables
        # match the latest dump. See 08_cleanup_old_batches.sql.
        #
        # Safety guard: refuse to delete older batches unless the CURRENT batch is
        # actually present in the target. This prevents a misconfigured or empty
        # IMPORT_BATCH_ID (e.g. a standalone --start-step 114 before the load)
        # from wiping every prior batch and leaving the table empty.
        current_count = self._fetch_scalar(
            "SELECT COUNT(*) FROM T_WC_WIKIDATA_STATEMENT WHERE IMPORT_BATCH_ID = %s",
            (self.import_batch_id,),
        )
        if int(current_count) <= 0:
            raise ValidationError(
                f"Refusing to clean older import batches: no statements found for the current "
                f"IMPORT_BATCH_ID '{self.import_batch_id}'. Load the current batch first "
                f"(run the full pipeline or --start-step 110) before cleanup."
            )

        sql_path = self._resolve_cleanup_sql_path()
        sql_text = sql_path.read_text(encoding="utf-8")
        sql_text = sql_text.replace("SET NAMES utf8mb4;", "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;")
        sql_text = sql_text.replace(
            "SET @IMPORT_BATCH_ID = 'BATCH_20260309_001';",
            f"SET @IMPORT_BATCH_ID = CONVERT('{self.import_batch_id}' USING utf8mb4) COLLATE utf8mb4_unicode_ci;",
        )
        statements = self._split_sql_statements(sql_text)
        total_deleted = 0
        connection = self._create_multi_statement_connection()
        try:
            with connection.cursor() as cursor:
                for index, statement in enumerate(statements, start=1):
                    normalized = statement.strip().upper()
                    if normalized in ("START TRANSACTION", "COMMIT"):
                        continue
                    cursor.execute(statement)
                    if normalized.startswith("DELETE"):
                        total_deleted += cursor.rowcount or 0
                    connection.commit()
                    cp.f_setservervariable(
                        f"{CRAWLER_PREFIX}cleanuplaststatement",
                        str(index),
                        "Last successfully committed statement index in the old-batch cleanup process",
                        0,
                    )
        finally:
            connection.close()
        print(f"114: deleted {total_deleted} rows from import batches older than {self.import_batch_id}")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}cleanupbatchid", self.import_batch_id, "Current import batch id used as the cutoff by the old-batch cleanup step", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}cleanuprowsdeleted", str(total_deleted), "Total rows deleted from target tables by the old-batch cleanup step (step 114)", 0)
        self._prune_stale_entity_rows()

    def _prune_stale_entity_rows(self) -> None:
        # WIKIDATA-CRAWLER-024. The entity tables have no IMPORT_BATCH_ID, so the batch
        # prune above never reaches them, and a row the dump stopped emitting stayed
        # forever: an episode once filed under SERIE, a season cached as an ITEM before
        # it was classified. Measured 2026-10-17: 54 613 such rows, 50 340 entities in
        # two tables (doc/sql/check-024-entities-in-several-tables-20261017.txt).
        #
        # The test is membership in the current batch's staging, not TIM_UPDATED: a
        # row is kept when its entity is staged in this batch, whether or not step 110
        # got to it, so a partial bulk load cannot turn into a deletion, and no clock
        # (Paris crawler variables against UTC NOW()) enters the decision. It relies on
        # step 115 running after this step: until then the current batch is in staging.
        #
        # Every table is measured before anything is deleted, and one refusal stops the
        # whole prune (entity_prune_refusal). doc/sql/check-024-entity-prune-dry-run.sql
        # is the read-only twin, for measuring what the next run will remove.
        if not entity_prune_enabled():
            print("114: entity prune disabled (ENTITY_PRUNE=0)")
            return
        tables = list(ENTITY_PRUNE_TABLES)
        if not v1_backfill_enabled():
            # Without the seed, item_cache no longer emits the V1 backfill (-023), and
            # the prune would remove those items, labels included, from the screen.
            tables = [pair for pair in tables if pair[0] != "T_WC_WIKIDATA_ITEM"]
            print("114: V1 backfill seed disabled, T_WC_WIKIDATA_ITEM left out of the entity prune")
        orphan_filter = (
            "NOT EXISTS (SELECT 1 FROM {stg} s WHERE s.ID_WIKIDATA = {row}.ID_WIKIDATA "
            "AND s.IMPORT_BATCH_ID = %s)"
        )
        plan = []
        refusals = []
        for table, stg in tables:
            total = self._fetch_scalar(f"SELECT COUNT(*) FROM {table}")
            staged = self._fetch_scalar(
                f"SELECT COUNT(*) FROM {stg} WHERE IMPORT_BATCH_ID = %s", (self.import_batch_id,)
            )
            orphans = self._fetch_scalar(
                f"SELECT COUNT(*) FROM {table} t WHERE " + orphan_filter.format(stg=stg, row="t"),
                (self.import_batch_id,),
            )
            print(f"114: {table}: {orphans} of {total} rows absent from batch {self.import_batch_id} ({staged} staged)")
            refusal = entity_prune_refusal(table, total, staged, orphans)
            if refusal:
                refusals.append(refusal)
            plan.append((table, stg, orphans))
        if refusals:
            raise ValidationError("Refusing to prune the entity tables: " + "; ".join(refusals))

        total_deleted = 0
        counts = []
        connection = create_staging_connection()
        try:
            for table, stg, orphans in plan:
                table_deleted = 0
                if orphans:
                    while True:
                        with connection.cursor() as cursor:
                            cursor.execute(
                                # Single-table DELETE takes no alias in MariaDB, and
                                # LIMIT needs the single-table form: qualify by name.
                                f"DELETE FROM {table} WHERE " + orphan_filter.format(stg=stg, row=table) + " LIMIT %s",
                                (self.import_batch_id, STAGING_CLEANUP_CHUNK_SIZE),
                            )
                            deleted = cursor.rowcount or 0
                        connection.commit()
                        table_deleted += deleted
                        if deleted < STAGING_CLEANUP_CHUNK_SIZE:
                            break
                total_deleted += table_deleted
                counts.append(f"{table.replace('T_WC_WIKIDATA_', '')}={table_deleted}")
        finally:
            connection.close()
        print(f"114: entity prune deleted {total_deleted} rows ({', '.join(counts)})")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}entityprunerowsdeleted", str(total_deleted), "Entity rows deleted by step 114 because the current batch no longer stages them (WIKIDATA-CRAWLER-024)", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}entityprunedetail", ", ".join(counts), "Entity rows deleted by step 114, per table (WIKIDATA-CRAWLER-024)", 0)

    def step_cleanup_staging_batches(self) -> None:
        # Prune STAGING the way step 114 prunes the targets: delete every STG_* row
        # whose IMPORT_BATCH_ID is strictly older than the current batch, so that once
        # a run has succeeded, staging holds exactly one batch, the one just loaded.
        #
        # Step 108 only deletes the CURRENT batch before loading it (that is what makes
        # a --start-step 108 resume safe), so without this step every run leaves its
        # predecessor behind: two full batches of staging, over 100 M rows and several
        # GB that nothing reads. See 13_cleanup_staging_old_batches.sql for the
        # hand-runnable twin of this step.
        #
        # Two guards, because this step deletes far more than step 114 does:
        #   1. the current batch must actually be IN staging. A wrong or empty
        #      IMPORT_BATCH_ID otherwise sorts above every real batch and would empty
        #      the staging tables completely.
        #   2. the current batch must already be in T_WC_WIKIDATA_STATEMENT. Older
        #      staging is only disposable once the new data has landed in the targets;
        #      until then it is the one thing a --start-step 110 resume could fall back
        #      on. EXISTS rather than COUNT(*): a batch is tens of millions of rows and
        #      the question is only whether there is one.
        staged = self._fetch_scalar(
            "SELECT EXISTS(SELECT 1 FROM STG_T_WC_WIKIDATA_STATEMENT WHERE IMPORT_BATCH_ID = %s) AS PRESENT",
            (self.import_batch_id,),
        )
        if int(staged) <= 0:
            raise ValidationError(
                f"Refusing to clean older staging batches: no staged statements for the current "
                f"IMPORT_BATCH_ID '{self.import_batch_id}'. Load staging first (--start-step 108)."
            )
        loaded = self._fetch_scalar(
            "SELECT EXISTS(SELECT 1 FROM T_WC_WIKIDATA_STATEMENT WHERE IMPORT_BATCH_ID = %s) AS PRESENT",
            (self.import_batch_id,),
        )
        if int(loaded) <= 0:
            raise ValidationError(
                f"Refusing to clean older staging batches: IMPORT_BATCH_ID '{self.import_batch_id}' "
                f"is not loaded in T_WC_WIKIDATA_STATEMENT yet. Run the bulk load first "
                f"(--start-step 110); older staging is the fallback until it succeeds."
            )

        # Same source of truth as step 108, so a table added to the loader is pruned
        # here without a second list to keep in sync. It leaves out the three
        # STG_*_MEDIA_RESOURCE* tables, which the pipeline never writes (step 112 fills
        # the target tables directly); 13_cleanup_staging_old_batches.sql covers them
        # for the rare case where something loaded them by hand.
        staging_tables = sorted({spec.table_name for spec in TABLE_SPECS})
        total_deleted = 0
        connection = create_staging_connection()
        try:
            for table_name in staging_tables:
                table_deleted = 0
                while True:
                    with connection.cursor() as cursor:
                        cursor.execute(
                            f"DELETE FROM {table_name} WHERE IMPORT_BATCH_ID < %s LIMIT %s",
                            (self.import_batch_id, STAGING_CLEANUP_CHUNK_SIZE),
                        )
                        deleted = cursor.rowcount or 0
                    connection.commit()
                    table_deleted += deleted
                    if deleted < STAGING_CLEANUP_CHUNK_SIZE:
                        break
                total_deleted += table_deleted
                if table_deleted:
                    print(f"115: {table_name}: {table_deleted} rows deleted")
                cp.f_setservervariable(
                    f"{CRAWLER_PREFIX}stagingcleanuplasttable",
                    table_name,
                    "Last staging table processed by the old-staging-batch cleanup step (step 115)",
                    0,
                )
        finally:
            connection.close()
        print(f"115: deleted {total_deleted} staging rows from import batches older than {self.import_batch_id}")
        cp.f_setservervariable(f"{CRAWLER_PREFIX}stagingcleanupbatchid", self.import_batch_id, "Current import batch id used as the cutoff by the old-staging-batch cleanup step (step 115)", 0)
        cp.f_setservervariable(f"{CRAWLER_PREFIX}stagingcleanuprowsdeleted", str(total_deleted), "Total rows deleted from staging tables by the old-staging-batch cleanup step (step 115)", 0)

    def _run_pass(
        self,
        *,
        pass_name: str,
        out_dir: Path,
        class_roots_json: Optional[Path],
        core_entity_ids_path: Optional[Path],
        referenced_item_ids_path: Optional[Path],
        candidate_person_ids_path: Optional[Path],
        referenced_person_ids_path: Optional[Path],
        extra_item_ids_path: Optional[Path] = None,
    ) -> None:
        out_dir.mkdir(parents=True, exist_ok=True)
        etl = WikidataDumpETL(
            out_dir=out_dir,
            pass_name=pass_name,
            dump_url=self.resolved_dump_url,
            dump_file=self.resolved_dump_file,
            class_roots_json=class_roots_json,
            core_entity_ids_path=core_entity_ids_path,
            referenced_item_ids_path=referenced_item_ids_path,
            candidate_person_ids_path=candidate_person_ids_path,
            referenced_person_ids_path=referenced_person_ids_path,
            extra_item_ids_path=extra_item_ids_path,
        )
        etl.run()

    def _validate_summary(self, out_dir: Path, expected_pass_name: str) -> Dict[str, int]:
        summary_path = out_dir / "run_summary.json"
        self._require_file(summary_path)
        import json
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        if summary.get("pass_name") != expected_pass_name:
            raise ValidationError(f"Unexpected pass_name in {summary_path}: {summary.get('pass_name')}")
        if summary.get("entities_seen", 0) <= 0:
            raise ValidationError(f"No entities seen in {summary_path}")
        return summary

    def _require_file(self, path: Path) -> None:
        if not path.exists() or path.stat().st_size == 0:
            raise ValidationError(f"Required file missing or empty: {path}")

    def _count_rows_by_batch(self, tables: List[str]) -> Dict[str, int]:
        connection = cp.f_getconnection()
        try:
            with connection.cursor() as cursor:
                results: Dict[str, int] = {}
                for table in tables:
                    cursor.execute(f"SELECT COUNT(*) AS CNT FROM {table} WHERE IMPORT_BATCH_ID = %s", (self.import_batch_id,))
                    row = cursor.fetchone()
                    results[table] = int(row["CNT"])
                return results
        finally:
            connection.close()

    def _count_rows(self, tables: List[str]) -> Dict[str, int]:
        connection = cp.f_getconnection()
        try:
            with connection.cursor() as cursor:
                results: Dict[str, int] = {}
                for table in tables:
                    cursor.execute(f"SELECT COUNT(*) AS CNT FROM {table}")
                    row = cursor.fetchone()
                    results[table] = int(row["CNT"])
                return results
        finally:
            connection.close()

    def _fetch_scalar(self, sql: str, params: tuple = ()) -> int:
        connection = cp.f_getconnection()
        try:
            with connection.cursor() as cursor:
                cursor.execute(sql, params)
                row = cursor.fetchone()
                if not row:
                    return 0
                return int(next(iter(row.values())))
        finally:
            connection.close()

    def _resolve_bulk_sql_path(self) -> Path:
        candidates = [
            BASE_DIR / DEFAULT_BULK_SQL_NAME,
            Path.cwd() / DEFAULT_BULK_SQL_NAME,
            SHARED_DIR / DEFAULT_BULK_SQL_NAME,
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
        searched = ", ".join(str(path) for path in candidates)
        raise ValidationError(f"Bulk-load SQL file not found. Searched: {searched}")

    def _resolve_media_sql_path(self) -> Path:
        candidates = [
            BASE_DIR / DEFAULT_MEDIA_RESOLVE_SQL_NAME,
            Path.cwd() / DEFAULT_MEDIA_RESOLVE_SQL_NAME,
            SHARED_DIR / DEFAULT_MEDIA_RESOLVE_SQL_NAME,
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
        searched = ", ".join(str(path) for path in candidates)
        raise ValidationError(f"Media-resolution SQL file not found. Searched: {searched}")

    def _resolve_cleanup_sql_path(self) -> Path:
        candidates = [
            BASE_DIR / DEFAULT_CLEANUP_SQL_NAME,
            Path.cwd() / DEFAULT_CLEANUP_SQL_NAME,
            SHARED_DIR / DEFAULT_CLEANUP_SQL_NAME,
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
        searched = ", ".join(str(path) for path in candidates)
        raise ValidationError(f"Old-batch cleanup SQL file not found. Searched: {searched}")

    def _resolve_live_db_schema_path(self) -> Path:
        candidates = [
            BASE_DIR / DEFAULT_LIVE_DB_SCHEMA_NAME,
            Path.cwd() / DEFAULT_LIVE_DB_SCHEMA_NAME,
            SHARED_DIR / DEFAULT_LIVE_DB_SCHEMA_NAME,
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
        searched = ", ".join(str(path) for path in candidates)
        raise ValidationError(f"Live-DB schema file not found. Searched: {searched}")

    def _apply_live_db_schema(self) -> None:
        """Idempotently apply additive DDL (CREATE TABLE / ADD COLUMN IF NOT EXISTS).

        Keeps a long-lived database in sync with what 01_create_schema.sql would
        only ever create on a fresh database: newly-added tables, and newly-added
        columns, which no CREATE TABLE IF NOT EXISTS can reach on a table that
        already exists. Safe to call repeatedly and from multiple steps.

        It runs before the staging load on purpose. The loader derives its INSERT
        columns from the NDJSON keys, so a column the ETL has started emitting and
        the database does not have yet fails step 108 on an unknown column, after
        a pass that has just streamed the dump for a day.
        """
        sql_path = self._resolve_live_db_schema_path()
        statements = self._split_sql_statements(sql_path.read_text(encoding="utf-8"))
        connection = self._create_multi_statement_connection()
        try:
            with connection.cursor() as cursor:
                for statement in statements:
                    cursor.execute(statement)
                    connection.commit()
        finally:
            connection.close()
        cp.f_setservervariable(
            f"{CRAWLER_PREFIX}livedbschemaapplied",
            sql_path.name,
            "Last live-DB additive schema script applied by the Wikidata dump crawler",
            0,
        )

    def _fetch_rows(self, sql: str, params: tuple = ()) -> List[Dict[str, object]]:
        connection = cp.f_getconnection()
        try:
            with connection.cursor() as cursor:
                cursor.execute(sql, params)
                return list(cursor.fetchall())
        finally:
            connection.close()

    def _split_sql_statements(self, sql_text: str) -> List[str]:
        statements: List[str] = []
        current_lines: List[str] = []
        for line in sql_text.splitlines():
            stripped = line.strip()
            if stripped.startswith("--"):
                continue
            current_lines.append(line)
        cleaned_sql = "\n".join(current_lines)
        for part in cleaned_sql.split(";"):
            statement = part.strip()
            if statement:
                statements.append(statement)
        return statements

    def _create_multi_statement_connection(self) -> pymysql.connections.Connection:
        return pymysql.connect(
            host=self._require_env("DB_HOST"),
            port=int(os.environ.get("DB_PORT", "3306")),
            user=self._require_env("DB_USER"),
            password=self._require_env("DB_PASSWORD"),
            database=self._require_env("DB_NAME"),
            charset="utf8mb4",
            collation="utf8mb4_unicode_ci",
            autocommit=False,
            cursorclass=pymysql.cursors.DictCursor,
            client_flag=CLIENT.MULTI_STATEMENTS,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the full Wikidata dump ETL, staging load, and bulk-load workflow.")
    parser.add_argument(
        "--start-step",
        type=int,
        default=101,
        help="Workflow step code to start from. Examples: 109 to start after staging load, 110 to run only bulk load + final validation, 112 to (re-)run only the media-resolution step, 114 to run only the old-batch cleanup, 115 to run only the staging cleanup.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    crawler = WikidataCrawler(start_step=args.start_step)
    crawler.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
