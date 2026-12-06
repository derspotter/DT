import os
import sys
import threading


class _LockedTextStream:
    def __init__(self, stream, lock):
        self._stream = stream
        self._lock = lock
        self._local = threading.local()

    def _get_buffer(self):
        return getattr(self._local, "buffer", "")

    def _set_buffer(self, value):
        self._local.buffer = value

    def write(self, data):
        if not data:
            return 0
        buffer = self._get_buffer() + str(data)
        written = len(data)
        while "\n" in buffer:
            line, buffer = buffer.split("\n", 1)
            with self._lock:
                self._stream.write(line + "\n")
                self._stream.flush()
        self._set_buffer(buffer)
        return written

    def writelines(self, lines):
        total = 0
        for line in lines:
            total += self.write(line)
        return total

    def flush(self):
        buffer = self._get_buffer()
        with self._lock:
            if buffer:
                self._stream.write(buffer)
                self._set_buffer("")
            return self._stream.flush()

    def isatty(self):
        return self._stream.isatty()

    @property
    def encoding(self):
        return getattr(self._stream, "encoding", None)

    def __getattr__(self, name):
        return getattr(self._stream, name)


_STREAM_LOCK = threading.RLock()
sys.stdout = _LockedTextStream(sys.stdout, _STREAM_LOCK)
sys.stderr = _LockedTextStream(sys.stderr, _STREAM_LOCK)

# Ensure imports work regardless of where the script is executed from
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../../dl_lit_project')))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../..')))
sys.path.append('/usr/src/app/dl_lit_project')
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))) # backend/scripts
sys.path.append('/usr/src/app/scripts')

import sqlite3
import json
import time
import argparse
import signal
import secrets
import random
import socket
import traceback
from collections import Counter, defaultdict, deque
from contextlib import contextmanager
from datetime import datetime
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from pathlib import Path

from dl_lit.db_manager import CLAIM_LOST, DatabaseManager
from dl_lit.app_settings import apply_app_settings_env, effective_env, settings_fingerprint
from dl_lit.utils import env_int, get_global_rate_limiter, reset_global_rate_limiter, set_global_rate_limiter
from dl_lit.OpenAlexScraper import OpenAlexCrossrefSearcher, process_single_reference
from dl_lit.new_dl import BibliographyEnhancer
from dl_lit.download_path import discard_download, download_ref, is_staged_path  # noqa: F401  (worker.download_ref)
from dl_lit.scraper_lab import execute_scraper_job

# Import constants
from reference_expansion import (
    DEFAULT_MAX_RELATED,
    DEFAULT_RELATED_DEPTH,
    DEFAULT_RELATED_DEPTH_UPSTREAM,
    DEFAULT_INCLUDE_UPSTREAM,
)

# One append handle per process for the pipeline log the UI reads (formerly one open() per line).
# Keyed on the resolved path; reopened after an OSError, when RAG_FEEDER_LOG_DIR changes, and when
# backend/src/index.js has rotated the file by renaming it (the path no longer names our inode).
_LOG_STATE = {"handle": None, "path": None}
_LOG_LOCK = threading.Lock()


def _close_log_handle():
    handle = _LOG_STATE["handle"]
    _LOG_STATE["handle"] = None
    _LOG_STATE["path"] = None
    if handle is not None:
        try:
            handle.close()
        except Exception:
            pass


def _log_handle_is_current(log_file: str) -> bool:
    handle = _LOG_STATE["handle"]
    if handle is None or _LOG_STATE["path"] != log_file:
        return False
    try:
        return os.path.samestat(os.fstat(handle.fileno()), os.stat(log_file))
    except (OSError, ValueError):
        return False


def _append_log_line(log_dir: str, line: str) -> None:
    # The escaped-format generation (D11); backend-pipeline.log is admin-only history.
    log_file = os.path.join(log_dir, "backend-pipeline-v2.log")
    with _LOG_LOCK:
        for attempt in range(2):
            try:
                if not _log_handle_is_current(log_file):
                    _close_log_handle()
                    os.makedirs(log_dir, exist_ok=True)
                    _LOG_STATE["handle"] = open(log_file, "a", encoding="utf-8")
                    _LOG_STATE["path"] = log_file
                _LOG_STATE["handle"].write(line + "\n")
                _LOG_STATE["handle"].flush()
                return
            except OSError:
                _close_log_handle()
                if attempt:
                    raise


def log(msg: str):
    timestamp = datetime.now().isoformat()
    formatted_msg = f"[{timestamp}] [DAEMON] {msg}"
    # stdout (docker logs) keeps the raw text, tracebacks stay readable.
    print(formatted_msg, flush=True)
    # Also append to the same pipeline log file that Node.js uses, so the UI can read it.
    # One record per line there: a traceback's continuation lines must never stand
    # apart from their header in the pipeline log (D11).
    file_line = formatted_msg.replace("\r\n", "\\n").replace("\r", "\\n").replace("\n", "\\n")
    log_dir = os.environ.get("RAG_FEEDER_LOG_DIR", "/usr/src/app/logs")
    try:
        _append_log_line(log_dir, file_line)
    except Exception as e:
        print(f"[DAEMON ERROR] Failed to write to log file: {e}", file=sys.stderr)


# A watchdog that has won a timed-out job or batch exits the worker with this code; docker's
# restart policy brings it back, and start-up recovery releases what it had claimed (D29).
JOB_TIMEOUT_EXIT_CODE = 75
# busy_timeout (ms) for the watchdog's ownership UPDATE and its final error heartbeat.
WATCHDOG_BUSY_TIMEOUT_MS = 1000
# Seconds the watchdog waits for heartbeat_lock before counting the attempt as not won.
WATCHDOG_LOCK_TIMEOUT_SECONDS = 1.0
# run() re-runs stale-job recovery at most this often.
RECOVERY_INTERVAL_SECONDS = 60
# K-M4 (D3): at a watchdog win, a running item counts a hung attempt once it has run this share
# of the deadline; a sibling that started late in the batch is spared.
HUNG_ITEM_MIN_RUN_FRACTION = 0.5
# Columns the hung-item write uses per tracked phase (the claim that item holds).
HUNG_ITEM_COLUMNS = {
    "enrich": {
        "status": "metadata_status", "error": "metadata_error", "claimed_by": "metadata_claimed_by",
        "claimed_at": "metadata_claimed_at", "lease": "metadata_lease_expires_at",
        "attempts": "metadata_attempt_count", "notes": False,
    },
    "download": {
        "status": "download_status", "error": "download_error", "claimed_by": "download_claimed_by",
        "claimed_at": "download_claimed_at", "lease": "download_lease_expires_at",
        "attempts": "download_attempt_count", "notes": True,  # status_notes, as move_entry_to_failed
    },
}


class ItemsLatched(Exception):
    """A watchdog won: no item starts any more (D3)."""


class JobClaimFailed(Exception):
    """A job's work-row claim failed (raise_errors=True): the job ended before any work (D11)."""
# Job types whose runner keeps its own run record (scraper_runs): the watchdog never times them
# out (no deadline, as before D29), and a recovered job's run record is marked failed.
UNWATCHED_JOB_TYPES = frozenset({"scrape_eurlex", "scrape_expert_groups"})

_EXPANSION_NOTICE_LOGGED = False


def _note_expansion_disabled(fetch_refs: bool, fetch_cites: bool):
    """Log once per process that requested expansion is ignored during enrichment."""
    global _EXPANSION_NOTICE_LOGGED
    if (fetch_refs or fetch_cites) and not _EXPANSION_NOTICE_LOGGED:
        _EXPANSION_NOTICE_LOGGED = True
        log("Expansion during enrichment is disabled: related works are not persisted; see the expansion plan")


def parse_duplicate_merge_marker(message: str | None) -> dict | None:
    """Parse DUPLICATE_MERGED marker emitted by db_manager promotion path."""
    if not message or "DUPLICATE_MERGED|" not in message:
        return None
    marker_text = message.split("DUPLICATE_MERGED|", 1)[1]
    marker_text = marker_text.rstrip("]").strip()
    data: dict[str, str] = {}
    for part in marker_text.split("|"):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        data[key.strip()] = value.strip()
    return data or None

class PipelineDaemon:
    def _build_enhancer(self, rate_limiter=None) -> BibliographyEnhancer:
        # llm_optional: the daemon never uses enhancer.client, so a half-configured
        # LLM provider (e.g. openai without key/model) must not halt the workers.
        return BibliographyEnhancer(
            db_manager=self.db,
            rate_limiter=rate_limiter if rate_limiter is not None else self.rate_limiter,
            email=self.mailto,
            output_folder=self.download_dir,
            llm_optional=True,
        )

    def refresh_app_settings(self) -> bool:
        """Re-read Admin settings; rebuild limiter, searcher and enhancer only on change.

        All three are built into locals first and published together with the
        fingerprint, so a failed build leaves the previous objects (including
        the global rate limiter) in place and the next call retries.
        """
        try:
            apply_app_settings_env(self.db_path)
            fingerprint = settings_fingerprint(effective_env())
        except sqlite3.OperationalError as exc:
            log(f"Could not read Admin settings, keeping previous: {exc}")
            return False
        if fingerprint == self._settings_fingerprint:
            return False
        # The searcher caches the OpenAlex key and the global limiter reads its RPS once,
        # so both are recreated together with the enhancer (cached LLM client).
        previous_global = get_global_rate_limiter()
        reset_global_rate_limiter()
        try:
            rate_limiter = get_global_rate_limiter()
            searcher = OpenAlexCrossrefSearcher(mailto=self.mailto, rate_limiter=rate_limiter)
            enhancer = self._build_enhancer(rate_limiter)
        except BaseException:
            set_global_rate_limiter(previous_global)
            raise
        self.rate_limiter = rate_limiter
        self.searcher = searcher
        self.enhancer = enhancer
        self._settings_fingerprint = fingerprint
        log("Admin settings changed; rebuilt searcher, rate limiter and enhancer")
        return True

    def __init__(self, db_path: str, role: str = "all"):
        self.db_path = db_path
        self.role = str(role or "all").strip().lower()
        self.db = DatabaseManager(db_path)
        self.heartbeat_conn = sqlite3.connect(db_path, timeout=3.0, check_same_thread=False)
        self.heartbeat_conn.execute("PRAGMA journal_mode=WAL")
        self.heartbeat_conn.execute("PRAGMA busy_timeout = 3000")
        self.heartbeat_lock = threading.RLock()
        apply_app_settings_env(db_path)
        self._settings_fingerprint = settings_fingerprint(effective_env())
        self.rate_limiter = get_global_rate_limiter()
        self.mailto = os.getenv("RAG_FEEDER_MAILTO", "spott@wzb.eu")
        self.searcher = OpenAlexCrossrefSearcher(mailto=self.mailto, rate_limiter=self.rate_limiter)
        
        project_dir = Path.cwd() / "dl_lit_project"
        self.download_dir = project_dir / "data" / "pdf_library"
        self.download_dir.mkdir(parents=True, exist_ok=True)
        
        self.enhancer = self._build_enhancer()
        self.db_lock = threading.RLock()
        self.running = True
        self.daemon_name = {
            "enrich": "enrich",
            "download": "download",
        }.get(self.role, "pipeline")
        self.heartbeat_interval_seconds = env_int("RAG_FEEDER_DAEMON_HEARTBEAT_SECONDS", 3, minimum=1)
        self._last_heartbeat_at = 0.0
        # hostname:pid repeats after an in-place container restart (same hostname,
        # PID 1 again), which would make a dead predecessor look like us; the
        # nonce keeps every process distinguishable.
        self.worker_id = f"daemon:{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(3)}"
        self.job_timeout_seconds = env_int("RAG_FEEDER_PIPELINE_JOB_TIMEOUT", 1800, minimum=60)
        self._init_work_state()
        self._ensure_heartbeat_table()
        self._recover_stale_running_jobs()
        self._last_recovery_at = time.time()
        self._heartbeat("starting", {"worker_id": self.worker_id}, force=True)
        log(f"Initialized {self.role} daemon worker {self.worker_id} at {db_path}")

    def _init_work_state(self):
        """Watchdog state (D29). `_work_lock` guards the generation, `_work_finished` and
        `_terminal`; `_terminal` latches once a watchdog has won and stays set until exit."""
        self._exit = os._exit
        self._work_lock = threading.Lock()
        self._work_generation = 0
        self._work_finished = True
        self._terminal = False
        self._after_watchdog_win = lambda: None  # test seam: runs right after the latch
        # D3: items running now, (phase, work id) -> start time on _running_clock. The lock is
        # held only for a dict operation or a copy, never across I/O; order _work_lock first.
        self._running_items = {}
        self._running_items_lock = threading.Lock()
        self._items_latched = False
        self._running_clock = time.monotonic  # test seam; the reporting budget reads it too

    def _begin_work(self) -> int | None:
        """Open a new work generation before anything is claimed; None once a watchdog won."""
        with self._work_lock:
            if self._terminal:
                return None
            self._work_generation += 1
            self._work_finished = False
            return self._work_generation

    def _end_work(self, generation: int) -> None:
        with self._work_lock:
            if generation == self._work_generation:
                self._work_finished = True

    def _direct_batch_timeout_seconds(self) -> float:
        return env_int("RAG_FEEDER_DIRECT_BATCH_TIMEOUT", self.job_timeout_seconds, minimum=60)

    def _claim_lease_seconds(self) -> int:
        """Work-row lease of this worker's claims: outlasts both watchdog deadlines (D2).

        Past the deadline the watchdog exits the worker and recovery takes over, so a claim
        never expires under a batch that is still legitimately running. The watchdog checks
        the deadline on a heartbeat tick, so the lease also covers one heartbeat interval.
        """
        deadline = max(self.job_timeout_seconds, self._direct_batch_timeout_seconds())
        return max(900, int(deadline) + int(self.heartbeat_interval_seconds) + 60)

    def _log_throttled(self, key, message: str, interval: float = 60.0) -> None:
        now = time.time()
        logged_at = self.__dict__.setdefault("_throttled_log_at", {})
        if now - logged_at.get(key, float("-inf")) >= interval:
            logged_at[key] = now
            log(message)

    def _ensure_heartbeat_table(self):
        with self.heartbeat_lock:
            cur = self.heartbeat_conn.cursor()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS daemon_heartbeat (
                    daemon_name TEXT PRIMARY KEY,
                    worker_id TEXT,
                    status TEXT,
                    details_json TEXT,
                    last_seen_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            self.heartbeat_conn.commit()

    def _heartbeat(self, status: str, details: dict | None = None, force: bool = False):
        """Upsert this daemon's heartbeat row. Never raises on an sqlite3.Error.

        If another connection holds the write lock past the busy timeout the beat is skipped
        (the next one retries), so neither a heartbeat thread nor the main loop dies of a long
        import. Lock contention and other database errors (including a DatabaseError such as
        "malformed") are logged apart, each at most once a minute.
        """
        now = time.time()
        if not force and (now - self._last_heartbeat_at) < self.heartbeat_interval_seconds:
            return
        with self.heartbeat_lock:
            try:
                cur = self.heartbeat_conn.cursor()
                cur.execute(
                    """
                    INSERT INTO daemon_heartbeat (daemon_name, worker_id, status, details_json, last_seen_at, updated_at)
                    VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                    ON CONFLICT(daemon_name) DO UPDATE SET
                        worker_id = excluded.worker_id,
                        status = excluded.status,
                        details_json = excluded.details_json,
                        last_seen_at = CURRENT_TIMESTAMP,
                        updated_at = CURRENT_TIMESTAMP
                    """,
                    (
                        self.daemon_name,
                        self.worker_id,
                        str(status or "idle"),
                        json.dumps(details or {}),
                    ),
                )
                self.heartbeat_conn.commit()
            except sqlite3.Error as exc:
                try:
                    if self.heartbeat_conn.in_transaction:
                        self.heartbeat_conn.rollback()
                except sqlite3.Error:
                    pass
                # Only lock contention is expected here; a read-only, full or failing database
                # is a real fault and must not read as "busy". Throttled per kind, so a recent
                # busy line never hides one.
                msg = str(exc).lower()
                busy = "locked" in msg or "busy" in msg
                logged_at = self.__dict__.setdefault("_heartbeat_error_logged_at", {})
                if now - logged_at.get(busy, 0.0) >= 60:
                    logged_at[busy] = now
                    log(f"Heartbeat skipped (database busy): {exc}" if busy else f"Heartbeat failed (database error): {exc}")
                return
        self._last_heartbeat_at = now

    def _start_heartbeat_thread(
        self,
        payload: dict,
        *,
        name: str,
        generation: int,
        deadline_seconds: float | None = None,
        on_deadline=None,
    ):
        """Beat "running" every interval until stopped; optionally also act as the watchdog.

        Each beat is wrapped so the thread never dies of one (D28). Once `deadline_seconds`
        have passed since the start, `on_deadline(generation)` runs on that beat and every later
        one until it returns True (won, lost, or stale). After a watchdog win the thread stops
        beating, so the terminal error heartbeat stays the last word.
        """
        stop_event = threading.Event()
        started = time.monotonic()

        def beat():
            watching = deadline_seconds is not None and on_deadline is not None
            while not stop_event.wait(self.heartbeat_interval_seconds):
                if watching and time.monotonic() - started >= deadline_seconds:
                    try:
                        if on_deadline(generation):
                            watching = False
                    except Exception as exc:  # noqa: BLE001 - the watchdog retries on the next beat
                        self._log_throttled(("watchdog", name), f"Watchdog {name} failed: {exc}")
                if self._terminal:
                    return
                # A bounded wait, so a long-held heartbeat_lock skips this beat instead of
                # stalling the watchdog's retries.
                if not self.heartbeat_lock.acquire(timeout=WATCHDOG_LOCK_TIMEOUT_SECONDS):
                    continue
                try:
                    self._heartbeat("running", payload, force=True)
                except Exception as exc:  # noqa: BLE001 - a beat must never end the thread
                    self._log_throttled(("beat", name), f"Heartbeat thread {name} beat failed: {exc}")
                finally:
                    self.heartbeat_lock.release()

        thread = threading.Thread(target=beat, name=name, daemon=True)
        thread.start()
        return stop_event, thread

    def _start_job_heartbeat(self, job: dict, *, generation: int):
        details = {
            "state": "running_job",
            "job_id": int(job["id"]),
            "job_type": str(job["job_type"]),
            "corpus_id": job.get("corpus_id"),
        }
        if str(job["job_type"]) in UNWATCHED_JOB_TYPES:
            # Beats only: a scraper run has no upper bound and its run record would stay
            # "running" if the worker exited under it.
            return self._start_heartbeat_thread(details, name=f"job-heartbeat-{job['id']}", generation=generation)
        deadline = self.job_timeout_seconds
        return self._start_heartbeat_thread(
            details,
            name=f"job-heartbeat-{job['id']}",
            generation=generation,
            deadline_seconds=deadline,
            on_deadline=lambda gen: self._job_deadline_reached(gen, details, deadline),
        )

    def _start_direct_batch_heartbeat(self, details: dict, *, generation: int):
        payload = {
            "state": "db_batch",
            "mode": "db-driven",
            "role": self.role,
            **(details or {}),
        }
        deadline = self._direct_batch_timeout_seconds()
        return self._start_heartbeat_thread(
            payload,
            name=f"direct-heartbeat-{self.role}",
            generation=generation,
            deadline_seconds=deadline,
            on_deadline=lambda gen: self._direct_batch_deadline_reached(gen, payload, deadline),
        )

    def _generation_is_live(self, generation: int) -> bool:
        """Caller holds _work_lock."""
        return generation == self._work_generation and not self._work_finished and not self._terminal

    def _claim_timed_out_job(self, job_id: int, error: str):
        """One ownership attempt: True (won), False (lost: completed or cancelled first), or
        an error message (not won; retry on the next beat)."""
        if not self.heartbeat_lock.acquire(timeout=WATCHDOG_LOCK_TIMEOUT_SECONDS):
            return "heartbeat lock busy"
        try:
            conn = self.heartbeat_conn
            previous_busy = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            conn.execute(f"PRAGMA busy_timeout = {WATCHDOG_BUSY_TIMEOUT_MS}")
            try:
                cur = conn.execute(
                    """
                    UPDATE pipeline_jobs
                       SET status='failed', finished_at=CURRENT_TIMESTAMP, result_json=?
                     WHERE id=? AND status='running' AND worker_id=?
                    """,
                    (json.dumps({"error": error}), job_id, self.worker_id),
                )
                changed = int(cur.rowcount or 0)
                conn.commit()
                return changed == 1
            except sqlite3.Error as exc:
                try:
                    if conn.in_transaction:
                        conn.rollback()
                except sqlite3.Error:
                    pass
                return str(exc) or exc.__class__.__name__
            finally:
                # A failed restore must not turn a committed win into "not won".
                try:
                    conn.execute(f"PRAGMA busy_timeout = {int(previous_busy)}")
                except sqlite3.Error:
                    pass
        except sqlite3.Error as exc:  # reading or setting busy_timeout before the UPDATE
            return str(exc) or exc.__class__.__name__
        finally:
            self.heartbeat_lock.release()

    def _job_deadline_reached(self, generation: int, details: dict, deadline: float) -> bool:
        job_id = int(details["job_id"])
        error = f"timed out after {deadline:g}s; worker restarted"
        with self._work_lock:
            if not self._generation_is_live(generation):
                return True
            outcome = self._claim_timed_out_job(job_id, error)
            if outcome is True:
                self._terminal = True
                running = self._latch_running_items()
                now = self._running_clock()
        if outcome is False:
            log(f"Job {job_id} passed its {deadline:g}s timeout but was completed or cancelled first; watchdog stands down.")
            return True
        if outcome is not True:
            self._log_throttled(
                ("watchdog-job", job_id),
                f"job {job_id} timed out but could not be marked failed: {outcome}",
            )
            return False
        self._finish_after_win(
            {**details, "state": "job_timeout", "error": error},
            f"Job {job_id} {error}: marked failed; exiting with code {JOB_TIMEOUT_EXIT_CODE}.",
            deadline, running, now,
        )
        return True

    def _direct_batch_deadline_reached(self, generation: int, payload: dict, deadline: float) -> bool:
        with self._work_lock:
            if not self._generation_is_live(generation):
                return True
            self._terminal = True
            running = self._latch_running_items()
            now = self._running_clock()
        error = f"timed out after {deadline:g}s; worker restarted"
        self._finish_after_win(
            {**payload, "state": "direct_batch_timeout", "error": error},
            f"Direct {payload.get('phase') or self.role} batch {error}; exiting with code {JOB_TIMEOUT_EXIT_CODE}.",
            deadline, running, now,
        )
        return True

    @contextmanager
    def _item_running(self, phase: str, work_id: int):
        """Track one item while its body runs (D3); refuse to start once a watchdog latched."""
        key = (phase, int(work_id))
        with self._running_items_lock:
            if self._items_latched:
                raise ItemsLatched(f"{phase} item {int(work_id)} not started: a watchdog won")
            self._running_items[key] = self._running_clock()
        try:
            yield
        finally:
            with self._running_items_lock:
                self._running_items.pop(key, None)

    def _latch_running_items(self) -> dict:
        """Stop new items and snapshot the running ones. Only inside the winner's _work_lock section."""
        with self._running_items_lock:
            self._items_latched = True
            return dict(self._running_items)

    def _hung_item_limit(self) -> int:
        return env_int("RAG_FEEDER_HUNG_ITEM_MAX_ATTEMPTS", 3, minimum=1)

    def _fail_hung_items(self, conn, running: dict, deadline: float, now: float) -> tuple[int, int]:
        """Fail the overdue items of the snapshot that reached the attempt limit; ``(failed, left)``.

        Runs on the caller's connection with heartbeat_lock held and the busy timeout set;
        commits, and raises sqlite3.Error (the caller rolls back).
        """
        limit = self._hung_item_limit()
        error = f"hung past the {deadline:g}s timeout; attempt limit {limit} reached"
        overdue = defaultdict(list)
        for (phase, work_id), started in running.items():
            if phase in HUNG_ITEM_COLUMNS and now - started >= deadline * HUNG_ITEM_MIN_RUN_FRACTION:
                overdue[phase].append(int(work_id))
        failed = 0
        for phase, ids in overdue.items():
            cols = HUNG_ITEM_COLUMNS[phase]
            notes_sql = ", status_notes = ?" if cols["notes"] else ""
            marks = ", ".join("?" for _ in ids)
            cur = conn.execute(
                f"""
                UPDATE works
                   SET {cols['status']} = 'failed', {cols['error']} = ?, {cols['claimed_by']} = NULL,
                       {cols['claimed_at']} = NULL, {cols['lease']} = NULL{notes_sql}
                 WHERE id IN ({marks}) AND {cols['status']} = 'in_progress' AND {cols['claimed_by']} = ?
                   AND COALESCE({cols['attempts']}, 0) >= ?
                """,
                [error] + ([error] if cols["notes"] else []) + ids + [self.worker_id, limit],
            )
            failed += int(cur.rowcount or 0)
        conn.commit()
        return failed, len(running) - failed

    def _finish_after_win(self, details: dict, message: str, deadline: float, running: dict, now: float) -> None:
        """Outside _work_lock, after the latch: the hung-item write, one error heartbeat, a log
        line, exit. Both writes share one busy budget of WATCHDOG_BUSY_TIMEOUT_MS (phase 5 bound)."""
        self._after_watchdog_win()
        try:
            hung_line = None
            hung_skipped = None
            skipped = None
            poisoned = False  # the connection still holds the unrecorded hung write
            close_error = None
            if self.heartbeat_lock.acquire(timeout=WATCHDOG_LOCK_TIMEOUT_SECONDS):
                try:
                    conn = self.heartbeat_conn
                    try:
                        previous_busy = conn.execute("PRAGMA busy_timeout").fetchone()[0]
                    except Exception as exc:  # noqa: BLE001 - the exit must not wait on reporting
                        hung_skipped = str(exc) or exc.__class__.__name__
                        skipped = f"{exc.__class__.__name__}: {exc}"
                    else:
                        budget_end = self._running_clock() + WATCHDOG_BUSY_TIMEOUT_MS / 1000

                        def budget_left_ms() -> int:
                            return int((budget_end - self._running_clock()) * 1000)

                        try:
                            left = budget_left_ms()
                            if left < 1:
                                hung_skipped = "reporting budget spent"
                            else:
                                try:
                                    conn.execute(f"PRAGMA busy_timeout = {left}")
                                    failed, remaining = self._fail_hung_items(conn, running, deadline, now)
                                    hung_line = (
                                        f"Watchdog: {failed} hung item(s) failed at the attempt limit, "
                                        f"{remaining} left for a retry after the restart."
                                    )
                                except Exception as exc:  # noqa: BLE001 - sqlite3.Error or worse; exit anyway
                                    hung_skipped = str(exc) or exc.__class__.__name__
                                    try:
                                        if conn.in_transaction:
                                            conn.rollback()
                                        still_open = conn.in_transaction
                                    except Exception:  # noqa: BLE001
                                        still_open = True
                                    if still_open:
                                        # Any later commit on this connection (our heartbeat, or the
                                        # main thread's next one) would persist the unrecorded write.
                                        poisoned = True
                                        skipped = "hung-item rollback failed; connection not reused"
                            left = budget_left_ms()
                            if skipped:
                                pass  # the connection is not reused
                            elif left < 1:
                                skipped = "reporting budget spent"
                            else:
                                try:
                                    conn.execute(f"PRAGMA busy_timeout = {left}")
                                    self._heartbeat("error", details, force=True)
                                except Exception as exc:  # noqa: BLE001 - the exit must not wait on reporting
                                    skipped = f"{exc.__class__.__name__}: {exc}"
                        finally:
                            try:
                                conn.execute(f"PRAGMA busy_timeout = {int(previous_busy)}")
                            except Exception:  # noqa: BLE001
                                pass
                finally:
                    if poisoned:
                        # Close the connection (discarding its open transaction) and keep
                        # heartbeat_lock until the exit, so no other thread can reach it.
                        try:
                            self.heartbeat_conn.close()
                        except Exception as exc:  # noqa: BLE001 - the exit must not wait on reporting
                            close_error = f"{exc.__class__.__name__}: {exc}"
                    else:
                        self.heartbeat_lock.release()
            else:
                skipped = f"heartbeat lock not free within {WATCHDOG_LOCK_TIMEOUT_SECONDS:g}s"
                hung_skipped = skipped
            if hung_line:
                log(hung_line)
            if hung_skipped:
                log(f"Watchdog: hung items not recorded ({hung_skipped}).")
            if skipped:
                log(f"Watchdog: terminal error heartbeat skipped ({skipped}).")
            if close_error:
                log(f"Watchdog: closing the heartbeat connection failed ({close_error}).")
            log(message)
        finally:
            self._exit(JOB_TIMEOUT_EXIT_CODE)

    # Job types this role claims (None = every type, for role "all").
    ROLE_JOB_TYPES = {
        "enrich": ("enrich", "pipeline_tick", "scrape_eurlex", "scrape_expert_groups"),
        "download": ("download",),
    }

    def _role_job_filter(self):
        types = self.ROLE_JOB_TYPES.get(self.role)
        if not types:
            return "", []
        return f"AND job_type IN ({','.join('?' for _ in types)})", list(types)

    def _recover_stale_running_jobs(self, heartbeat_stale_seconds: int = 600, *, periodic: bool = False):
        """Requeue running jobs of this role whose worker is gone.

        `periodic=True` (run()'s 60 s call) reclaims only from owners that are positively
        dead, never by job age or heartbeat staleness, and never this worker's own jobs: a live
        owner whose job holds the write lock can look stale and overdue while it still runs,
        and handing its job out again would execute it twice. See
        `_recover_dead_owners_only`. The full rule below is the start-up rule.

        A job is considered abandoned when any of these hold:
        - it ran longer than the job timeout (the original rule);
        - it was claimed by this daemon's predecessor: the heartbeat row for our
          daemon_name names a different worker_id, and there is only ever one
          process per daemon_name, so that process is dead (container restart);
        - its worker_id has no heartbeat at all, or none within
          heartbeat_stale_seconds.
        Runs for every role at start-up, so a routine container restart never
        leaves a job stuck in 'running' until a role-"all" worker happens by.
        """
        if periodic:
            return self._recover_dead_owners_only()
        role_sql, role_params = self._role_job_filter()
        cur = self.db.conn.cursor()
        cur.execute(
            f"""
            UPDATE pipeline_jobs
               SET status = 'pending',
                   started_at = NULL,
                   worker_id = NULL
             WHERE status = 'running'
               {role_sql}
               AND (
                    started_at IS NULL
                    OR datetime(started_at) <= datetime('now', ?)
                    OR worker_id IS NULL
                    OR worker_id IN (
                         SELECT worker_id FROM daemon_heartbeat
                          WHERE daemon_name = ? AND worker_id IS NOT NULL AND worker_id != ?
                    )
                    OR worker_id NOT IN (
                         SELECT worker_id FROM daemon_heartbeat
                          WHERE worker_id IS NOT NULL
                            AND status != 'stopped'
                            AND datetime(last_seen_at) > datetime('now', ?)
                    )
               )
            RETURNING id, job_type, parameters_json
            """,
            role_params
            + [f"-{self.job_timeout_seconds} seconds", self.daemon_name, self.worker_id, f"-{int(heartbeat_stale_seconds)} seconds"],
        )
        recovered = cur.fetchall()
        requeued = len(recovered)
        self._fail_scraper_runs_of(recovered)
        self.db.conn.commit()
        if requeued:
            log(f"Recovered {requeued} abandoned pipeline job(s) for role '{self.role}'.")
        # The dead workers also hold work-row claims (15 min leases). Without
        # this, the requeued job finds nothing eligible and completes empty.
        released = self._release_work_claims(
            where_claimed_by=(
                "claimed_by IN (SELECT worker_id FROM daemon_heartbeat WHERE daemon_name = ? AND worker_id IS NOT NULL AND worker_id != ?)"
                " OR claimed_by NOT IN (SELECT worker_id FROM daemon_heartbeat WHERE worker_id IS NOT NULL AND status != 'stopped' AND datetime(last_seen_at) > datetime('now', ?))"
            ),
            params=[self.daemon_name, self.worker_id, f"-{int(heartbeat_stale_seconds)} seconds"],
            keep_live_cli=True,
        )
        if released:
            log(f"Released {released} work claim(s) held by dead workers.")
        return requeued

    def _fail_scraper_runs_of(self, recovered_jobs) -> None:
        """Mark the scraper_runs row of every recovered scraper job failed (K-I1).

        `recovered_jobs` are (id, job_type, parameters_json) rows. The requeued job sets its run
        back to 'running' when it is picked up again. Runs inside the caller's transaction.
        """
        run_ids = []
        for _job_id, job_type, params_json in recovered_jobs:
            if job_type not in UNWATCHED_JOB_TYPES:
                continue
            try:
                run_id = int((json.loads(params_json or "{}") or {}).get("run_id") or 0)
            except (TypeError, ValueError, AttributeError):
                run_id = 0
            if run_id > 0:
                run_ids.append(run_id)
        if not run_ids:
            return
        try:
            cur = self.db.conn.execute(
                f"""
                UPDATE scraper_runs
                   SET status = 'failed', error = ?, finished_at = CURRENT_TIMESTAMP
                 WHERE status = 'running' AND id IN ({','.join('?' for _ in run_ids)})
                """,
                ["The worker stopped while this run was in progress; its job was requeued."] + run_ids,
            )
        except sqlite3.OperationalError as e:
            if "no such table" in str(e).lower():
                return
            raise
        if cur.rowcount:
            log(f"Marked {int(cur.rowcount)} interrupted scraper run(s) failed: {run_ids}.")

    def _periodic_owner_is_dead(self):
        """The owner test of periodic recovery, as a function of a worker_id (1 = dead).

        Positively dead: its heartbeat row says 'stopped'; or it is a daemon worker or a
        `dl_lit download-pdfs` run (daemon:<host>:<pid>:<nonce>, cli:<host>:<pid>:<nonce>) on
        this host whose pid is gone; or any other owner without a heartbeat row. A daemon or
        CLI owner on another host is never reclaimed here (a CLI writes no heartbeat; its
        lease ends its claim), and neither is a live pid on this host, even when it shares
        our daemon_name (a second same-role worker). A predecessor that a container restart replaced (same hostname, PID 1
        again) is start-up recovery's job.
        """
        beats = {
            wid: status
            for wid, status in self.db.conn.execute(
                "SELECT worker_id, status FROM daemon_heartbeat WHERE worker_id IS NOT NULL"
            ).fetchall()
        }
        host = socket.gethostname()

        def dead(owner):
            if owner is None or owner == self.worker_id:
                return 0
            if beats.get(owner) == "stopped":
                return 1
            parts = str(owner).split(":")
            if len(parts) != 4 or parts[0] not in ("daemon", "cli") or not parts[2].isdigit():
                return 0 if owner in beats else 1
            if parts[1] != host:
                return 0
            try:
                os.kill(int(parts[2]), 0)
            except ProcessLookupError:
                return 1
            except OSError:
                return 0  # exists, but not ours to signal
            return 0

        return dead

    def _recover_dead_owners_only(self) -> int:
        """Periodic recovery: requeue jobs and release work claims of positively dead owners."""
        role_sql, role_params = self._role_job_filter()
        self.db.conn.create_function("rf_owner_dead", 1, self._periodic_owner_is_dead())
        cur = self.db.conn.cursor()
        cur.execute(
            f"""
            UPDATE pipeline_jobs
               SET status = 'pending', started_at = NULL, worker_id = NULL
             WHERE status = 'running'
               {role_sql}
               AND rf_owner_dead(worker_id) = 1
            RETURNING id, job_type, parameters_json
            """,
            role_params,
        )
        recovered = cur.fetchall()
        requeued = len(recovered)
        self._fail_scraper_runs_of(recovered)
        self.db.conn.commit()
        if requeued:
            log(f"Recovered {requeued} pipeline job(s) of dead workers for role '{self.role}'.")
        released = self._release_work_claims(where_claimed_by="rf_owner_dead(claimed_by) = 1", params=[])
        if released:
            log(f"Released {released} work claim(s) held by dead workers.")
        return requeued

    # (status column, claimed_by column, lease column, status to return to)
    ROLE_CLAIMS = {
        "enrich": [("metadata_status", "metadata_claimed_by", "metadata_claimed_at", "metadata_lease_expires_at", "pending")],
        "download": [("download_status", "download_claimed_by", "download_claimed_at", "download_lease_expires_at", "queued")],
    }
    ROLE_CLAIMS["all"] = ROLE_CLAIMS["enrich"] + ROLE_CLAIMS["download"]

    def _release_work_claims(self, where_claimed_by: str, params: list, *, keep_live_cli: bool = False) -> int:
        """Return in_progress work rows whose claim matches to their queue state.

        `where_claimed_by` is an SQL condition over the placeholder `claimed_by`,
        which is substituted with the role's claimed_by column. `keep_live_cli` keeps a
        `cli:` claim whose lease has not ended: a CLI writes no heartbeat row (start-up only).
        """
        total = 0
        cur = self.db.conn.cursor()
        for status_col, by_col, at_col, lease_col, back_to in self.ROLE_CLAIMS.get(self.role, []):
            cond = where_claimed_by.replace("claimed_by", by_col)
            extra_sql, extra_params = "", []
            if keep_live_cli:
                extra_sql = f" AND NOT ({by_col} LIKE 'cli:%' AND COALESCE({lease_col}, 0) > ?)"
                extra_params = [int(time.time())]
            try:
                cur.execute(
                    f"""
                    UPDATE works
                       SET {status_col} = ?, {by_col} = NULL, {at_col} = NULL, {lease_col} = NULL
                     WHERE {status_col} = 'in_progress' AND {by_col} IS NOT NULL AND ({cond}){extra_sql}
                    """,
                    [back_to] + list(params) + extra_params,
                )
                total += int(cur.rowcount or 0)
            except sqlite3.OperationalError as e:
                # Only an old schema is tolerable here. A lock or I/O error must
                # surface: the pipeline job was already requeued, and a claim
                # left behind would make it complete empty.
                msg = str(e).lower()
                if "no such table" in msg or "no such column" in msg:
                    log(f"Work claim release skipped ({status_col}): {e}")
                    continue
                raise
        self.db.conn.commit()
        return total

    def _release_own_running_jobs(self):
        """On shutdown, hand the job we were working on back to the queue."""
        try:
            cur = self.db.conn.cursor()
            cur.execute(
                """
                UPDATE pipeline_jobs
                   SET status = 'pending', started_at = NULL, worker_id = NULL
                 WHERE status = 'running' AND worker_id = ?
                """,
                (self.worker_id,),
            )
            released = int(cur.rowcount or 0)
            self.db.conn.commit()
            claims = self._release_work_claims("claimed_by = ?", [self.worker_id])
            if released or claims:
                log(f"Released {released} running job(s) and {claims} work claim(s) back to the queue before exit.")
            return released
        except Exception as e:  # noqa: BLE001 - best effort during shutdown
            log(f"Could not release running jobs on shutdown: {e}")
            return 0

    def _install_signal_handlers(self):
        """docker stop/restart sends SIGTERM; treat it like Ctrl-C so the
        graceful path (release job, final heartbeat) runs within the grace period."""
        if threading.current_thread() is not threading.main_thread():
            return

        def _terminate(signum, _frame):
            raise KeyboardInterrupt(f"signal {signum}")

        try:
            signal.signal(signal.SIGTERM, _terminate)
        except (ValueError, OSError):
            pass

    def fetch_next_job(self):
        """Fetch the next pending job from the queue with interactive-priority ordering."""
        cur = self.db.conn.cursor()
        role_filter = ""
        if self.role == "enrich":
            role_filter = "AND job_type IN ('enrich', 'pipeline_tick', 'scrape_eurlex', 'scrape_expert_groups')"
        elif self.role == "download":
            role_filter = "AND job_type = 'download'"
        try:
            cur.execute("BEGIN IMMEDIATE")
            cur.execute(
                f"""
                SELECT id, corpus_id, job_type, parameters_json
                FROM pipeline_jobs
                WHERE status = 'pending'
                  {role_filter}
                ORDER BY
                    CASE
                        WHEN job_type = 'download' AND corpus_id IS NOT NULL THEN 0
                        WHEN job_type = 'enrich' AND corpus_id IS NOT NULL THEN 1
                        WHEN job_type = 'download' THEN 2
                        WHEN job_type = 'enrich' THEN 3
                        WHEN job_type = 'pipeline_tick' AND corpus_id IS NOT NULL THEN 4
                        WHEN job_type = 'pipeline_tick' THEN 5
                        ELSE 6
                    END ASC,
                    created_at ASC,
                    id ASC
                LIMIT 1
                """
            )
            row = cur.fetchone()
            if not row:
                self.db.conn.commit()
                return None

            job_id, corpus_id, job_type, params_json = row
            cur.execute(
                """
                UPDATE pipeline_jobs
                   SET status = 'running',
                       started_at = CURRENT_TIMESTAMP,
                       worker_id = ?
                 WHERE id = ?
                   AND status = 'pending'
                """,
                (self.worker_id, job_id),
            )
            if int(cur.rowcount or 0) != 1:
                self.db.conn.rollback()
                return None

            self.db.conn.commit()
            return {
                "id": job_id,
                "corpus_id": corpus_id,
                "job_type": job_type,
                "params": json.loads(params_json) if params_json else {}
            }
        except Exception:
            self.db.conn.rollback()
            raise

    def _has_pending_interactive_jobs(self) -> bool:
        cur = self.db.conn.cursor()
        cur.execute(
            """
            SELECT 1
            FROM pipeline_jobs
            WHERE status = 'pending'
              AND corpus_id IS NOT NULL
              AND job_type IN ('enrich', 'download')
            LIMIT 1
            """
        )
        return cur.fetchone() is not None

    def _has_pending_corpus_download_jobs(self) -> bool:
        cur = self.db.conn.cursor()
        cur.execute(
            """
            SELECT 1
            FROM pipeline_jobs
            WHERE status = 'pending'
              AND corpus_id IS NOT NULL
              AND job_type = 'download'
            LIMIT 1
            """
        )
        return cur.fetchone() is not None

    def mark_job_completed(self, job_id: int, result: dict):
        cur = self.db.conn.cursor()
        cur.execute(
            """
            UPDATE pipeline_jobs
               SET status = 'completed',
                   finished_at = CURRENT_TIMESTAMP,
                   result_json = ?
             WHERE id = ?
               AND status = 'running'
               AND worker_id = ?
            """,
            (json.dumps(result), job_id, self.worker_id)
        )
        self.db.conn.commit()
        return int(cur.rowcount or 0) > 0

    def enqueue_job(self, corpus_id: int | None, job_type: str, params: dict) -> int:
        cur = self.db.conn.cursor()
        cur.execute(
            "INSERT INTO pipeline_jobs (corpus_id, job_type, status, parameters_json) VALUES (?, ?, 'pending', ?)",
            (corpus_id, job_type, json.dumps(params or {})),
        )
        self.db.conn.commit()
        return int(cur.lastrowid)

    def mark_job_failed(self, job_id: int, error_msg: str):
        cur = self.db.conn.cursor()
        cur.execute(
            """
            UPDATE pipeline_jobs
               SET status = 'failed',
                   finished_at = CURRENT_TIMESTAMP,
                   result_json = ?
             WHERE id = ?
               AND status = 'running'
               AND worker_id = ?
            """,
            (json.dumps({"error": error_msg}), job_id, self.worker_id)
        )
        self.db.conn.commit()
        return int(cur.rowcount or 0) > 0

    # Pauses between the attempts of a terminal job write (3 attempts in all, D11).
    TERMINAL_WRITE_BACKOFF_SECONDS = (0.25, 0.5)

    def _write_job_end(self, write, job_id: int, payload):
        """Run a terminal job write (`mark_job_completed`/`mark_job_failed`), retrying on sqlite3.Error.

        Up to 3 attempts with a short pause between them; the last attempt's error is raised.
        """
        attempts = len(self.TERMINAL_WRITE_BACKOFF_SECONDS) + 1
        for attempt in range(attempts):
            try:
                return write(job_id, payload)
            except sqlite3.Error as error:
                try:
                    if self.db.conn.in_transaction:
                        self.db.conn.rollback()
                except sqlite3.Error:
                    pass
                if attempt == attempts - 1:
                    raise
                log(f"Job {job_id}: terminal write attempt {attempt + 1} failed ({error}); retrying.")
                time.sleep(self.TERMINAL_WRITE_BACKOFF_SECONDS[attempt])

    # --- MARKING LOGIC ---
    def do_mark(self, corpus_id: int, limit: int):
        # Canonical works no longer require a separate raw-marking step.
        return {"requested": limit, "marked": 0, "available": None, "ids": []}

    # --- ENRICHMENT LOGIC ---
    def _enrich_single(self, entry, fetch_refs, fetch_cites, max_cites, rel_down, rel_up, max_rel):
        attempts = 3
        last_diag = {}
        for attempt in range(attempts):
            ref = {
                "title": entry.get("title"), "authors": entry.get("authors") or [],
                "doi": entry.get("doi"), "year": entry.get("year"),
                "container-title": entry.get("source"), "volume": entry.get("volume"),
                "issue": entry.get("issue"), "pages": entry.get("pages"),
                "abstract": entry.get("abstract"), "keywords": entry.get("keywords"),
            }
            enriched, diag = process_single_reference(
                ref, self.searcher, self.rate_limiter,
                fetch_references=False, fetch_citations=False,
                max_citations=max_cites, related_depth=rel_down,
                related_depth_upstream=rel_up, max_related_per_reference=max_rel, return_diagnostics=True
            )
            last_diag = diag or {}
            if enriched:
                return int(entry["id"]), enriched, {"status": "matched", "attempts": attempt + 1, "diagnostics": last_diag}
            if (diag or {}).get("status") != "api_error":
                break
            time.sleep(0.5 * (2 ** attempt) + random.uniform(0, 0.15))
            
        status = (last_diag or {}).get("status") or "no_match"
        return int(entry["id"]), None, {"status": status, "attempts": attempt + 1, "diagnostics": last_diag}

    def _raw_download_fetch(self, entry: dict) -> dict:
        """Network half of the raw-download fallback (a pool thread; no DB access).

        Returns ``{"pending_work_id", "download_result", "checksum", "downloaded_file"}`` with a
        staged file the caller must record or discard, or a ``raw_download_failed`` payload.
        """
        pending_work_id = int(entry["id"])
        ref = {
            "title": entry.get("title"),
            "authors": entry.get("authors") or [],
            "doi": entry.get("doi"),
            "type": entry.get("type") or "",
            "year": entry.get("year"),
            "open_access_url": entry.get("url"),
            "url": entry.get("url"),
            "openalex_json": None,
        }

        def failure(category, detail):
            return {
                "pending_work_id": pending_work_id,
                "action": "raw_download_failed",
                "failure_category": category,
                "failure_detail": detail,
            }

        fetched = None
        try:
            try:
                download_result, checksum, _trace = download_ref(
                    self.enhancer, ref, self.download_dir, part_suffix=f".part-{secrets.token_hex(4)}"
                )
            except Exception as exc:
                return failure("enhancer_exception", str(exc))

            if download_result is None:
                return failure(ref.get("download_failure_category"), ref.get("download_failure_detail"))

            fp = str(download_result["downloaded_file"])
            if not is_staged_path(fp):
                # A staged request must come back staged: anything else bypasses the exclusive publish.
                log(f"Work {pending_work_id}: the raw downloader returned an unstaged file ({fp}); not recorded.")
                return failure("unstaged_download", f"unstaged file {fp}")
            fetched = {
                "pending_work_id": pending_work_id,
                "download_result": download_result,
                "checksum": checksum,
                "downloaded_file": fp,
            }
            return fetched
        finally:
            if fetched is None:
                # Every other outcome: the enhancer records a staged path in the ref before it
                # finishes, so a later failure (an exception included) must not leave it behind.
                self._discard_fetched(ref)

    @staticmethod
    def _discard_fetched(fetched) -> None:
        """Remove a fetch's staged file; a published PDF is a separate hard link."""
        staged = (fetched or {}).get("downloaded_file")
        if is_staged_path(staged):
            discard_download(staged)

    def _record_raw_download(self, pending_work_id: int, fetched: dict) -> tuple[bool, dict]:
        """DB half of the raw-download fallback (the main thread); the staged file goes on every outcome."""
        if not (fetched or {}).get("downloaded_file"):
            return False, fetched  # the fetch's failure payload
        download_result = fetched["download_result"]
        fp = fetched["downloaded_file"]
        try:
            with self.db_lock:
                downloaded_id, move_error = self.db.mark_raw_work_downloaded(
                    pending_work_id,
                    download_result,
                    fp,
                    fetched["checksum"],
                    download_result.get("download_source", "unknown"),
                    claimed_by=self.worker_id,
                    part_path=fp,
                )
        finally:
            self._discard_fetched(fetched)

        if move_error == CLAIM_LOST:
            self._enrich_claim_lost(pending_work_id)
            return False, {"pending_work_id": pending_work_id, "action": CLAIM_LOST}
        if downloaded_id is None:
            # Success is the returned row id: an error text can be empty.
            category = "checksum_unavailable" if move_error == "checksum_unavailable" else "move_to_downloaded_failed"
            return False, {
                "pending_work_id": pending_work_id,
                "action": "raw_download_failed",
                "failure_category": category,
                "failure_detail": move_error or "move_to_downloaded_failed",
            }

        return True, {
            "pending_work_id": pending_work_id,
            "action": "downloaded_after_enrich_failure",
            "downloaded_id": int(downloaded_id),
            "source": download_result.get("download_source", "unknown"),
            "route": download_result.get("download_route"),
        }

    def _discard_future_fetch(self, future) -> None:
        """Wait for a pool task whose result is not recorded and discard its staged file."""
        try:
            fetched = future.result()[3]
        except Exception:
            return  # no fetch result: nothing was staged for the caller
        self._discard_fetched(fetched)

    def _enrich_then_fetch(self, entry, *args):
        """Pool task (D10): the enrichment lookup, then on no match the raw-download fetch. No DB access.

        Each runs in its own, sequential ``_item_running`` context; ``ItemsLatched`` from either
        reaches the main loop through the future. Returns ``(enriched, enrich_meta, error, fetched)``.
        """
        error = None
        try:
            _, enriched, enrich_meta = self._tracked_enrich(entry, *args)
        except ItemsLatched:
            raise
        except Exception as exc:
            enriched, enrich_meta, error = None, {"status": "api_error"}, str(exc)
        fetched = None
        if not enriched:
            with self._item_running("enrich", int(entry["id"])):
                try:
                    fetched = self._raw_download_fetch(entry)
                except ItemsLatched:
                    raise
                except Exception as exc:
                    # The raw download's own failure: the enrich half's outcome above stands.
                    log(f"Work {int(entry['id'])}: raw-download fetch raised {type(exc).__name__}: {exc}\n{traceback.format_exc()}")
                    fetched = {
                        "pending_work_id": int(entry["id"]),
                        "action": "raw_download_failed",
                        "failure_category": "fetch_exception",
                        "failure_detail": f"{type(exc).__name__}: {exc}",
                    }
        return enriched, enrich_meta, error, fetched

    def _enrich_claim_lost(self, work_id: int) -> None:
        log(f"Work {work_id}: enrich claim lost before its result was written; result discarded.")

    def _tracked_enrich(self, entry, *args):
        with self._item_running("enrich", int(entry["id"])):
            return self._enrich_single(entry, *args)

    def _tracked_download(self, row):
        with self._item_running("download", int(row["id"])):
            return self._download_single(row)

    def do_enrich(self, corpus_id: int, limit: int, workers: int, expansion: dict, pending_work_ids: list[int] | None = None):
        target_ids = [int(value) for value in (pending_work_ids or []) if str(value).strip().isdigit() and int(value) > 0]
        try:
            to_process = self.db.claim_enrich_batch(
                limit=max(1, int(limit or 1)),
                corpus_id=corpus_id,
                claimed_by=self.worker_id,
                lease_seconds=self._claim_lease_seconds(),
                target_ids=target_ids,
                raise_errors=True,
            )
        except sqlite3.Error as e:
            raise JobClaimFailed(f"enrich claim failed: {e}") from e
        for row in to_process:
            for key in ("authors", "keywords"):
                if isinstance(row.get(key), str):
                    try:
                        row[key] = json.loads(row[key])
                    except Exception:
                        pass

        if not to_process:
            return {
                "processed": 0,
                "promoted": 0,
                "queued": 0,
                "failed": 0,
                "skipped": 0,
                "duplicates_merged": 0,
                "results": [],
            }

        processed, promoted, queued, failed, duplicates_merged = 0, 0, 0, 0, 0
        skipped = 0  # results discarded because the claim was lost (D2)

        def claim_lost(work_id):
            nonlocal skipped
            self._enrich_claim_lost(work_id)
            skipped += 1
            results.append({"pending_work_id": work_id, "action": CLAIM_LOST})
        results, errors = [], []
        
        rel_down = max(0, int(expansion.get("relatedDepthDownstream", 0) or 0))
        rel_up = max(0, int(expansion.get("relatedDepthUpstream", 0) or 0))
        fetch_refs = bool(expansion.get("includeDownstream", False)) and rel_down > 0
        fetch_cites = bool(expansion.get("includeUpstream", False)) and rel_up > 0
        max_cites = expansion.get("maxCitations", 100)
        max_rel = expansion.get("maxRelated", 30)
        _note_expansion_disabled(fetch_refs, fetch_cites)

        # Items in flight (D10): one pool, refilled as items complete. Pool threads do network
        # work only (_enrich_then_fetch); every DB access below runs on this thread.
        in_flight_cfg = env_int("RAG_FEEDER_ENRICH_WAVE_SIZE", 2, minimum=1)
        in_flight = max(1, min(len(to_process), workers, 32, in_flight_cfg))
        unstarted = deque(to_process)
        deferred_reason = None
        remaining_ids = []

        latched = False
        with ThreadPoolExecutor(max_workers=in_flight) as executor:
            futures = {}

            def submit_next():
                entry = unstarted.popleft()
                futures[executor.submit(
                    self._enrich_then_fetch, entry, fetch_refs, fetch_cites, max_cites, rel_down, rel_up, max_rel
                )] = entry

            def refill():
                nonlocal latched
                while unstarted and len(futures) < in_flight:
                    if self._items_latched:
                        latched = True  # a watchdog won: nothing more is submitted
                        return
                    submit_next()

            try:
                # The first in_flight items start without a yield check, as the first wave did.
                refill()
                while futures:
                    done, _ = wait(futures, return_when=FIRST_COMPLETED)
                    for future in done:
                        entry = futures.pop(future)
                        pending_work_id = int(entry["id"])
                        never_started = False
                        enriched, enrich_meta, enrich_error, fetched = None, None, None, None
                        if not latched:
                            try:
                                enriched, enrich_meta, enrich_error, fetched = future.result()
                            except ItemsLatched:
                                never_started = True  # its claim stays for start-up recovery
                            except Exception as exc:
                                log(f"Work {pending_work_id}: enrich task raised {type(exc).__name__}: {exc}\n{traceback.format_exc()}")
                                enriched, enrich_meta, enrich_error = None, {"status": "api_error"}, str(exc)
                        # Checked immediately before the record: once a watchdog won, nothing is
                        # written; the rows keep their claims for start-up recovery, and the exit
                        # follows. (Raw publication's in-transaction claim check is the last guard.)
                        if latched or never_started or self._items_latched:
                            latched = True
                            if fetched is not None:
                                self._discard_fetched(fetched)
                            else:
                                self._discard_future_fetch(future)
                            continue
                        processed += 1
                        if enrich_error is not None:
                            errors.append(enrich_error)

                        if not enriched:
                            if fetched is None:
                                raw_downloaded, raw_download_result = False, None
                            else:
                                raw_downloaded, raw_download_result = self._record_raw_download(pending_work_id, fetched)
                            if raw_downloaded:
                                results.append(raw_download_result)
                                continue
                            if (raw_download_result or {}).get("action") == CLAIM_LOST:
                                skipped += 1  # _record_raw_download logged the claim-lost line
                                results.append(raw_download_result)
                                continue
                            reason = "Metadata fetch failed"
                            if (raw_download_result or {}).get("failure_category") == "checksum_unavailable":
                                reason = "checksum_unavailable"
                            moved_id, err = self.db.mark_metadata_failed(pending_work_id, reason, claimed_by=self.worker_id)
                            if err == CLAIM_LOST:
                                claim_lost(pending_work_id)
                                continue
                            failed += 1
                            if moved_id is None:
                                errors.append(f"Work {pending_work_id}: could not mark metadata failed: {err or 'no row'}")
                            result_payload = {"pending_work_id": pending_work_id, "action": "failed_enrichment"}
                            if raw_download_result:
                                result_payload["raw_download"] = raw_download_result
                            results.append(result_payload)
                            continue

                        wid, err = self.db.apply_enriched_metadata(pending_work_id, enriched, claimed_by=self.worker_id)
                        if err == CLAIM_LOST:
                            claim_lost(pending_work_id)
                            continue
                        if not wid:
                            dup = parse_duplicate_merge_marker(err)
                            if dup:
                                duplicates_merged += 1
                                canonical_table = dup.get("table") or ""
                                canonical_id_raw = dup.get("id") or ""
                                queue_id_raw = dup.get("queue_id") or ""
                                queued_flag = (dup.get("queued") or "") == "1"
                                if canonical_table == "works" and queued_flag:
                                    queued += 1
                                results.append(
                                    {
                                        "pending_work_id": pending_work_id,
                                        "action": "duplicate_merged",
                                        "canonical_table": canonical_table,
                                        "canonical_id": int(canonical_id_raw) if canonical_id_raw.isdigit() else None,
                                        "queue_id": int(queue_id_raw) if queue_id_raw.isdigit() else None,
                                        "queued": queued_flag,
                                    }
                                )
                            else:
                                reset_ok, reset_err = self.db.reset_enrich_claim(
                                    pending_work_id, state="pending", error=err or "promotion_failed", selected=0,
                                    claimed_by=self.worker_id,
                                )
                                if reset_err == CLAIM_LOST:
                                    claim_lost(pending_work_id)
                                    continue
                                failed += 1
                                errors.append(err or f"Promotion failed for pending work {pending_work_id}")
                                if reset_ok is not True:
                                    # The row keeps its claim until the lease ends: say why (F2).
                                    reset_msg = f"Work {pending_work_id}: could not reset the enrich claim: {reset_err or 'no row'}"
                                    log(reset_msg)
                                    errors.append(reset_msg)
                                results.append({"pending_work_id": pending_work_id, "action": "promotion_failed", "error": err})
                            continue

                        promoted += 1
                        qid, qerr = self.db.enqueue_for_download(int(wid))
                        if qid:
                            queued += 1
                            results.append({"pending_work_id": pending_work_id, "work_id": int(wid), "queue_id": int(qid), "action": "queued"})
                        else:
                            results.append({"pending_work_id": pending_work_id, "work_id": int(wid), "action": "enqueue_skipped"})

                    if latched or self._items_latched:
                        latched = True  # a watchdog won: nothing more starts, the exit follows
                        continue
                    if deferred_reason is None and unstarted:
                        # Yields are checked before each refill, at most once per completion.
                        if self._has_pending_corpus_download_jobs():
                            deferred_reason = "pending_download"
                        elif corpus_id is None and self._has_pending_interactive_jobs():
                            deferred_reason = "interactive_backlog"
                    if deferred_reason is None:
                        refill()  # re-checks the latch before each submit, after the yield query
            finally:
                # Only after an error escaped the loop: the in-flight fetches' staged files go too.
                for future in list(futures):
                    self._discard_future_fetch(future)

        if latched:
            deferred_reason = None  # the unstarted rows keep their claims for start-up recovery
        elif deferred_reason:
            remaining_ids = [int(entry["id"]) for entry in unstarted]
            # Unstarted rows go back now, so the continuation job can claim them at once.
            if not self._release_deferred_enrich_rows(remaining_ids):
                remaining_ids = []  # still claimed: no continuation, the lease hands them back
            if deferred_reason == "pending_download":
                log(
                    f"Yielding enrich batch after {processed} item(s); {len(remaining_ids)} pending work row(s) remain and a corpus download job is pending."
                )
            else:
                log(
                    f"Yielding global enrich batch after {processed} item(s); {len(remaining_ids)} pending work row(s) remain and an interactive corpus job is waiting."
                )

        return {
            "processed": processed,
            "promoted": promoted,
            "queued": queued,
            "failed": failed,
            "skipped": skipped,
            "duplicates_merged": duplicates_merged,
            "targeted_ids": target_ids,
            "deferred": bool(deferred_reason),
            "deferred_reason": deferred_reason,
            "remaining_pending_work_ids": remaining_ids,
            "errors": errors,
            "results": results,
        }

    def _release_deferred_enrich_rows(self, remaining_ids: list[int]) -> bool:
        """Hand the unstarted rows of a deferred enrich batch back at once (D2).

        False when the release failed: the rows stay claimed until their lease ends (then
        recovery or any claim takes them), so the caller enqueues no continuation for them,
        which would find none of them eligible and complete empty. The deferral goes ahead."""
        try:
            with self.db_lock:
                self.db.release_enrich_claims(remaining_ids, self.worker_id)
        except sqlite3.Error as exc:
            log(f"Could not release {len(remaining_ids)} deferred enrich row(s): {exc}; no continuation job, they wait for their lease.")
            return False
        return True

    def _download_single(self, row):
        qid = int(row["id"])
        authors_raw = row.get("authors")
        authors = []
        if isinstance(authors_raw, str):
            try:
                authors = json.loads(authors_raw)
            except (json.JSONDecodeError, TypeError):
                authors = [authors_raw]
        elif isinstance(authors_raw, list):
            authors = authors_raw

        # DatabaseManager uses a shared sqlite connection. Keep DB mutations and lookups serialized
        # while still allowing network/download work to run in parallel.
        with self.db_lock:
            dup_table, dup_id, dup_field = self.db.find_downloaded_duplicate(row, authors)
        if dup_table == "works" and dup_id is not None:
            with self.db_lock:
                ok, msg = self.db.merge_duplicate_queued_work(qid, dup_table, dup_id, dup_field, claimed_by=self.worker_id)
            if msg == CLAIM_LOST:
                return self._download_claim_lost(qid)
            if ok:
                return "skipped", {"queue_id": qid, "action": "dropped_duplicate"}
            if msg != "duplicate_target_gone":
                log(f"Work {qid}: duplicate merge into works {dup_id} failed: {msg}")
                return self._fail_download(qid, "duplicate_merge_failed", msg or "duplicate_merge_failed", [], [])
            # The target is no longer downloaded: download the row as usual.

        ref = {
            "title": row.get("title"),
            "authors": authors,
            "doi": row.get("doi"),
            "type": row.get("type") or row.get("entry_type") or "",
            "year": row.get("year"),
            "open_access_url": row.get("url_source") or row.get("url"),
            "openalex_json": row.get("openalex_json"),
        }
        try:
            return self._download_and_record(qid, ref)
        finally:
            # The staged file goes on every outcome; a published PDF is a separate hard link.
            staged = ref.get("downloaded_file")
            if is_staged_path(staged):
                discard_download(staged)

    def _download_claim_lost(self, qid: int):
        log(f"Work {qid}: download claim lost before its result was written; result discarded.")
        return "skipped", {"queue_id": qid, "action": "claim_lost"}

    def _fail_download(
        self, qid: int, reason: str, detail: str, attempted_sources: list, trace: list, *, stored: str | None = None
    ):
        """Mark the claimed row failed (``stored`` is the row's reason text, default ``reason``).
        A write that fails is logged and reported as an error."""
        with self.db_lock:
            marked_id, fail_error = self.db.mark_download_failed(qid, stored or reason, claimed_by=self.worker_id)
        if fail_error == CLAIM_LOST:
            return self._download_claim_lost(qid)
        if marked_id is None:
            # Success is the returned row id: an error text can be empty (RAISE(ABORT, '')).
            fail_error = fail_error or "mark_download_failed returned no row"
        data = {
            "queue_id": qid,
            "action": "failed",
            "failure_category": reason,
            "failure_detail": detail,
            "attempted_sources": attempted_sources,
            "_trace": trace,
        }
        if marked_id is None:
            log(f"Work {qid}: could not mark the download failed ({fail_error}); its claim stays until recovery.")
            data["failure_detail"] = f"{detail}; marking it failed also failed: {fail_error}"
            return "error", data
        return "failed", data

    def _download_and_record(self, qid: int, ref: dict):
        try:
            result, checksum, trace = download_ref(
                self.enhancer, ref, self.download_dir, part_suffix=f".part-{secrets.token_hex(4)}"
            )
        except Exception as exc:
            return "error", {
                "queue_id": qid,
                "action": "failed",
                "failure_category": "enhancer_exception",
                "failure_detail": str(exc),
                "attempted_sources": [],
                "_trace": list(ref.get("download_trace") or []),
            }

        attempted_sources = []
        for event in trace:
            source_name = event.get("source")
            if source_name and source_name not in attempted_sources:
                attempted_sources.append(source_name)

        if result is None:
            failure_category = ref.get("download_failure_category") or "download_failed"
            failure_detail = ref.get("download_failure_detail") or ref.get("download_reason") or "download_failed"
            return self._fail_download(qid, failure_category, failure_detail, attempted_sources, trace)

        fp = str(result["downloaded_file"])
        if not is_staged_path(fp):
            # A staged request must come back staged: anything else bypasses the exclusive publish.
            log(f"Work {qid}: the downloader returned an unstaged file ({fp}); not recorded.")
            return self._fail_download(qid, "unstaged_download", f"unstaged file {fp}", attempted_sources, trace)
        ref["downloaded_file"] = fp  # what the caller's finally discards
        with self.db_lock:
            downloaded_id, move_error = self.db.move_entry_to_downloaded(
                qid, result, fp, checksum, result.get("download_source", "unknown"),
                claimed_by=self.worker_id, part_path=fp,
            )
        if move_error == CLAIM_LOST:
            return self._download_claim_lost(qid)
        if move_error or not downloaded_id:
            reason = "checksum_unavailable" if move_error == "checksum_unavailable" else "move_to_downloaded_failed"
            # Store and log the real error (F3): a failed row is not claimed again.
            stored = f"{reason}: {move_error}" if move_error and move_error != reason else reason
            log(f"Work {qid}: download not recorded ({stored}).")
            return self._fail_download(qid, reason, move_error or reason, attempted_sources, trace, stored=stored)

        return "downloaded", {
            "queue_id": qid,
            "action": "downloaded",
            "downloaded_id": int(downloaded_id),
            "source": result.get("download_source", "unknown"),
            "route": result.get("download_route"),
            "_trace": trace,
        }

    # --- DOWNLOAD LOGIC ---
    def do_download(self, corpus_id: int, limit: int):
        # Prevent one very large queued job (e.g. batchSize=3000) from monopolizing
        # the single daemon loop for a long period.
        per_job_max = env_int("RAG_FEEDER_DOWNLOAD_JOB_MAX", 150, minimum=1, maximum=5000)
        effective_limit = min(max(1, int(limit or 1)), per_job_max)
        if effective_limit != limit:
            log(f"Clamped download job batch from {limit} to {effective_limit} (RAG_FEEDER_DOWNLOAD_JOB_MAX={per_job_max})")

        try:
            rows = self.db.claim_download_batch(
                limit=effective_limit,
                corpus_id=corpus_id,
                claimed_by=self.worker_id,
                lease_seconds=self._claim_lease_seconds(),
                raise_errors=True,
            )
        except sqlite3.Error as e:
            raise JobClaimFailed(f"download claim failed: {e}") from e
        if not rows:
            return {"processed": 0, "downloaded": 0, "failed": 0, "skipped": 0, "results": []}

        processed, downloaded, failed, skipped = 0, 0, 0, 0
        results, errors = [], []
        source_stats = defaultdict(lambda: {"attempts": 0, "successes": 0, "failures": 0, "duration_ms": 0})
        failure_reasons = Counter()

        # Download multiple files concurrently. Be careful not to overwhelm the disk or rate limiters.
        # Max out at min(limit, configured cap) parallel downloads.
        # Keep env configurable so operators can tune throughput without code changes.
        max_workers_cfg = env_int("RAG_FEEDER_DOWNLOAD_WORKERS", 16, minimum=1, maximum=128)
        max_download_workers = min(len(rows), max_workers_cfg)
        
        with ThreadPoolExecutor(max_workers=max_download_workers) as executor:
            futures = {executor.submit(self._tracked_download, row): row for row in rows}
            for future in as_completed(futures):
                processed += 1
                try:
                    status, data = future.result()
                    trace = data.pop("_trace", []) if isinstance(data, dict) else []
                    for event in trace:
                        if event.get("phase") != "download":
                            continue
                        source_name = event.get("source") or "unknown"
                        source_stats[source_name]["attempts"] += 1
                        if event.get("outcome") == "success":
                            source_stats[source_name]["successes"] += 1
                        elif event.get("outcome") == "failure":
                            source_stats[source_name]["failures"] += 1
                        if event.get("duration_ms") is not None:
                            source_stats[source_name]["duration_ms"] += int(event.get("duration_ms") or 0)
                    if status == "skipped":
                        skipped += 1
                        results.append(data)
                    elif status == "downloaded":
                        downloaded += 1
                        results.append(data)
                    elif status == "failed":
                        failed += 1
                        failure_reasons[data.get("failure_category") or "unknown"] += 1
                        results.append(data)
                    elif status == "error":
                        failed += 1
                        failure_reasons[data.get("failure_category") or "unknown"] += 1
                        errors.append(data.get("failure_detail") or data.get("failure_category") or "download_error")
                        results.append({k: v for k, v in data.items() if k != "failure_detail"})
                except Exception as exc:
                    failed += 1
                    failure_reasons["worker_exception"] += 1
                    errors.append(str(exc))

        source_stats_out = {}
        for source_name, metrics in source_stats.items():
            attempts = int(metrics["attempts"])
            successes = int(metrics["successes"])
            failures_count = int(metrics["failures"])
            duration_ms = int(metrics["duration_ms"])
            source_stats_out[source_name] = {
                "attempts": attempts,
                "successes": successes,
                "failures": failures_count,
                "avg_duration_ms": round(duration_ms / attempts, 1) if attempts else 0.0,
            }

        return {
            "processed": processed,
            "downloaded": downloaded,
            "failed": failed,
            "skipped": skipped,
            "errors": errors,
            "failure_reasons": dict(failure_reasons),
            "source_stats": source_stats_out,
            "results": results,
        }

    def _run_direct_enrich_cycle(self):
        # Settings were refreshed by run() right before fetch_next_job().
        default_limit = env_int("RAG_FEEDER_ENRICH_BATCH_SIZE", 10, minimum=1)
        default_workers = env_int("RAG_FEEDER_ENRICH_WORKERS", 6, minimum=1)
        result = self.do_enrich(None, default_limit, default_workers, {})
        return result if (result or {}).get("processed", 0) > 0 else None

    def _run_direct_download_cycle(self):
        # Settings were refreshed by run() right before fetch_next_job().
        default_limit = env_int("RAG_FEEDER_DOWNLOAD_BATCH_SIZE", 50, minimum=1)
        result = self.do_download(None, default_limit)
        return result if (result or {}).get("processed", 0) > 0 else None

    def _process_job(self, job: dict, *, generation: int) -> None:
        """Run one claimed job under its heartbeat/watchdog thread; ends `generation`."""
        log(f"Picked up job {job['id']} of type '{job['job_type']}'")
        self._heartbeat(
            "running",
            {
                "state": "running_job",
                "job_id": int(job["id"]),
                "job_type": str(job["job_type"]),
                "corpus_id": job.get("corpus_id"),
            },
            force=True,
        )
        try:
            heartbeat_stop, heartbeat_thread = self._start_job_heartbeat(job, generation=generation)
        except BaseException:
            self._end_work(generation)
            raise
        corpus_id = job.get("corpus_id")
        params = job.get("params", {})
        result = None
        record_failed = False  # a claim failure whose failure write failed: exit 75 (D11)
        end_unrecorded = False

        try:
            if job["job_type"] == "enrich":
                limit = params.get("limit", 10)
                workers = params.get("workers", 6)
                expansion = params.get("expansion", {})
                pending_work_ids = params.get("pending_work_ids") or []
                result = self.do_enrich(corpus_id, limit, workers, expansion, pending_work_ids=pending_work_ids)
                remaining_ids = [int(value) for value in (result or {}).get("remaining_pending_work_ids") or [] if str(value).isdigit()]
                if remaining_ids:
                    continuation_params = dict(params)
                    continuation_params["pending_work_ids"] = remaining_ids
                    continuation_params["limit"] = len(remaining_ids)
                    continuation_id = self.enqueue_job(corpus_id, "enrich", continuation_params)
                    result["continuation_job_id"] = continuation_id

            elif job["job_type"] == "download":
                limit = params.get("batchSize", 3)
                result = self.do_download(corpus_id, limit)

            elif job["job_type"] == "pipeline_tick":
                cfg = params.get("config", {})
                limit = cfg.get("promoteBatchSize", 10)
                workers = cfg.get("promoteWorkers", 6)

                if corpus_id is None and self._has_pending_interactive_jobs():
                    result = {
                        "deferred": True,
                        "reason": "interactive_backlog_before_mark",
                    }
                else:
                    m_res = self.do_mark(corpus_id, limit)
                    if corpus_id is None and self._has_pending_interactive_jobs():
                        result = {
                            "marked": m_res,
                            "deferred": True,
                            "reason": "interactive_backlog_after_mark",
                        }
                    else:
                        e_res = self.do_enrich(corpus_id, limit, workers, {})
                        if corpus_id is None and self._has_pending_interactive_jobs():
                            result = {
                                "marked": m_res,
                                "enriched": e_res,
                                "deferred": True,
                                "reason": "interactive_backlog_after_enrich",
                            }
                        else:
                            result = {"marked": m_res, "enriched": e_res}

            elif job["job_type"] in {"scrape_eurlex", "scrape_expert_groups"}:
                run_id = int(params.get("run_id") or 0)
                if run_id <= 0:
                    raise ValueError("Scraper job missing run_id")
                artifacts_root = str(params.get("artifacts_root") or os.getenv("RAG_FEEDER_ARTIFACTS_DIR") or "artifacts")
                result = execute_scraper_job(self.db_path, run_id, artifacts_root)

            else:
                raise ValueError(f"Unknown job type: {job['job_type']}")

            updated = self._write_job_end(self.mark_job_completed, job["id"], result or {})
            if updated:
                log(f"Successfully completed job {job['id']}")
            elif self._terminal:
                log(f"Job {job['id']} finished execution after it was timed out by the watchdog; completion not recorded.")
            else:
                log(f"Job {job['id']} finished execution but was already cancelled; completion not recorded.")
            self._heartbeat(
                "idle",
                {
                    "state": "job_completed",
                    "job_id": int(job["id"]),
                    "job_type": str(job["job_type"]),
                    "corpus_id": corpus_id,
                },
                force=True,
            )

        except Exception as e:
            import traceback
            err_msg = traceback.format_exc()
            log(f"Job {job['id']} failed: {e}")
            try:
                updated = self._write_job_end(self.mark_job_failed, job["id"], err_msg)
            except sqlite3.Error as write_error:
                updated = False
                end_unrecorded = True
                if isinstance(e, JobClaimFailed):
                    # Its claim failed, so no work was done: the job would stay 'running' under
                    # this live worker, which periodic recovery never reclaims. Exit below, and
                    # start-up recovery requeues it (D11).
                    log(
                        f"Job {job['id']}: the failure could not be recorded ({write_error}); "
                        f"exiting with code {JOB_TIMEOUT_EXIT_CODE} so start-up recovery requeues it."
                    )
                    record_failed = True
                else:
                    # The job did work (a scraper's artifacts are committed): a replay could
                    # repeat it, so it is not requeued now (as before D11).
                    log(
                        f"Job {job['id']}: its end could not be recorded ({write_error}); "
                        "it stays running until start-up recovery after the next restart."
                    )
            if not updated and not end_unrecorded:
                if self._terminal:
                    log(f"Job {job['id']} failure not recorded because it was already timed out by the watchdog.")
                else:
                    log(f"Job {job['id']} failure not recorded because it was already cancelled.")
            self._heartbeat(
                "error",
                {
                    "state": "job_failed",
                    "job_id": int(job["id"]),
                    "job_type": str(job["job_type"]),
                    "corpus_id": corpus_id,
                    "error": str(e),
                },
                force=True,
            )
        finally:
            self._end_work(generation)
            heartbeat_stop.set()
            heartbeat_thread.join(timeout=1)
        if record_failed:
            self._exit(JOB_TIMEOUT_EXIT_CODE)

    # Direct (job-less) batch cycles per role, run in turn when no job is pending.
    DIRECT_CYCLES = {
        "enrich": (("enrich", "_run_direct_enrich_cycle"),),
        "download": (("download", "_run_direct_download_cycle"),),
        "all": (("enrich", "_run_direct_enrich_cycle"), ("download", "_run_direct_download_cycle")),
    }

    def _run_direct_cycles(self) -> dict | None:
        """Run this role's direct cycles, each under the direct-batch heartbeat thread.

        Returns the summed counters when any cycle processed something, else None. A failing
        cycle does not skip the next one. Failures are logged and listed under "errors" next to
        the counters; with no counters to report they are raised to the main loop.
        """
        totals = None
        failures = []
        for phase, method_name in self.DIRECT_CYCLES.get(self.role, ()):
            generation = self._begin_work()  # each cycle claims rows
            if generation is None:  # a watchdog won: claim nothing until the exit
                break
            try:
                heartbeat_stop, heartbeat_thread = self._start_direct_batch_heartbeat(
                    {"phase": phase}, generation=generation
                )
            except BaseException:
                self._end_work(generation)
                raise
            result = None
            try:
                result = getattr(self, method_name)()
            except Exception as exc:
                failures.append((f"{phase} cycle failed: {exc}", exc))
            finally:
                self._end_work(generation)
                heartbeat_stop.set()
                heartbeat_thread.join(timeout=1)
            if result:
                totals = totals or {}
                for key in ("processed", "promoted", "queued", "downloaded", "failed"):
                    totals[key] = totals.get(key, 0) + int(result.get(key, 0) or 0)
        if failures:
            messages = [message for message, _ in failures]
            if totals is None:
                raise RuntimeError("; ".join(messages)) from failures[0][1]
            for message in messages:
                log(message)
            totals["errors"] = messages
        return totals

    def _wait_for_exit(self):
        """A watchdog has won and is exiting the process: claim nothing, start nothing."""
        log("A watchdog has failed timed-out work; claiming no new work until the worker exits.")
        while self.running:
            time.sleep(0.5)

    def run(self):
        log(f"{self.role} daemon starting. Waiting for work...")
        self._install_signal_handlers()
        while self.running:
            try:
                self._heartbeat("idle", {"state": "polling", "mode": "db-driven", "role": self.role})
                self.refresh_app_settings()  # before claiming: a failure must not claim a job
                now = time.time()
                if now - self._last_recovery_at >= RECOVERY_INTERVAL_SECONDS:
                    self._last_recovery_at = now
                    self._recover_stale_running_jobs(periodic=True)
                generation = self._begin_work()
                if generation is None:
                    self._wait_for_exit()
                    continue
                job = None
                try:
                    job = self.fetch_next_job()
                finally:
                    if not job:
                        self._end_work(generation)
                if job:
                    self._process_job(job, generation=generation)
                    continue
                direct_result = self._run_direct_cycles()
                if direct_result:
                    self._heartbeat(
                        "running",
                        {
                            "state": "processed_batch",
                            "mode": "db-driven",
                            "role": self.role,
                            "result": direct_result,
                        },
                        force=True,
                    )
                    continue
                time.sleep(5)
            except KeyboardInterrupt:
                log("Received shutdown signal. Exiting gracefully...")
                self.running = False
                self._release_own_running_jobs()
                self._heartbeat("stopped", {"state": "keyboard_interrupt"}, force=True)
            except Exception as e:
                log(f"Critical error in main loop: {e}")
                try:
                    self._heartbeat("error", {"state": "loop_exception", "error": str(e)}, force=True)
                except Exception as beat_error:  # the loop must survive a failing error beat
                    log(f"Error heartbeat failed: {beat_error}")
                time.sleep(10)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DT Pipeline Daemon")
    parser.add_argument("--db-path", required=True, help="Path to SQLite DB")
    parser.add_argument("--role", choices=["all", "enrich", "download"], default="all", help="Worker role")
    args = parser.parse_args()
    
    daemon = PipelineDaemon(args.db_path, role=args.role)
    daemon.run()
