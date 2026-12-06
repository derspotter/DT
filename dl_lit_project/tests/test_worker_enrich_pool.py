"""The enrich worker refills one pool; pool threads do network work only (PY-08, spec D10).

The fakes replace the enrichment lookup and ``download_ref`` (no network) and record the thread
of every ``DatabaseManager`` access. Events order the items; each wait has a cap only so that a
regression fails instead of hanging, and every assertion is on order, counts or threads.
"""
import sqlite3
import threading

import pytest

from tests.test_download_path import _insert_work
from tests.test_worker_recovery import _daemon

WAIT_CAP = 5  # seconds; a regression fails on the flag it leaves, never on elapsed time


class _ThreadRecordingDb:
    """Delegates to the real DatabaseManager and records the thread of every attribute access."""

    def __init__(self, db, seen):
        object.__setattr__(self, "_db", db)
        object.__setattr__(self, "_seen", seen)

    def __getattr__(self, name):
        self._seen.append((name, threading.current_thread()))
        return getattr(self._db, name)

    def __setattr__(self, name, value):
        setattr(self._db, name, value)


class _Module:
    """The loaded worker module's globals (load_worker does not register it in sys.modules)."""

    def __init__(self, namespace, monkeypatch):
        self._ns, self._mp = namespace, monkeypatch

    def patch(self, name, value):
        self._mp.setitem(self._ns, name, value)


def _setup(monkeypatch, tmp_path, n, in_flight="2"):
    monkeypatch.setenv("RAG_FEEDER_ENRICH_WAVE_SIZE", in_flight)
    monkeypatch.setenv("RAG_FEEDER_LOG_DIR", str(tmp_path / "logs"))
    daemon = _daemon(monkeypatch, tmp_path, "enrich")
    daemon.download_dir = str(tmp_path)
    mod = _Module(type(daemon).do_enrich.__globals__, monkeypatch)
    ids = [_insert_work(daemon.db, f"P{i}", year=2020, metadata_status="pending") for i in range(n)]
    monkeypatch.setattr(daemon, "_has_pending_interactive_jobs", lambda: False)
    monkeypatch.setattr(daemon, "_has_pending_corpus_download_jobs", lambda: False)
    return mod, daemon, ids


def _row(tmp_path, wid):
    c = sqlite3.connect(tmp_path / "lit.db", timeout=5)
    row = c.execute(
        "SELECT metadata_status, metadata_claimed_by, download_status FROM works WHERE id = ?", (wid,)
    ).fetchone()
    c.close()
    return row


def _no_download(enhancer, ref, download_dir, *, part_suffix=None):
    return None, "", []


def test_a_blocked_item_holds_back_no_other_item(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 4)
    a, b, c, d = ids
    others_recorded = threading.Event()
    recorded, a_saw = [], []
    real_fail = daemon.db.mark_metadata_failed

    def mark_failed(work_id, *args, **kwargs):
        out = real_fail(work_id, *args, **kwargs)
        recorded.append(work_id)
        if {b, c, d} <= set(recorded):
            others_recorded.set()
        return out

    def enrich_single(entry, *args):
        if int(entry["id"]) == a:
            a_saw.append(others_recorded.wait(WAIT_CAP))
        return int(entry["id"]), None, {"status": "no_match"}

    monkeypatch.setattr(daemon.db, "mark_metadata_failed", mark_failed)
    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    mod.patch("download_ref", _no_download)

    result = daemon.do_enrich(None, 4, 2, {})

    assert a_saw == [True]  # B, C and D were recorded while A still blocked
    assert recorded == [b, c, d, a]
    assert (result["processed"], result["failed"]) == (4, 4)


def test_a_failed_enrichment_fetches_on_a_pool_thread_while_the_next_item_enriches(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 3)
    x, y, z = ids
    z_enriched = threading.Event()
    fetch_threads, x_saw = {}, []

    def enrich_single(entry, *args):
        if int(entry["id"]) == z:
            z_enriched.set()
        return int(entry["id"]), None, {"status": "no_match"}

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        wid = next(i for i in ids if f"P{ids.index(i)}" == ref["title"])
        fetch_threads[wid] = threading.current_thread()
        if wid == x:
            x_saw.append(z_enriched.wait(WAIT_CAP))
        return None, "", []

    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    mod.patch("download_ref", download)

    result = daemon.do_enrich(None, 3, 2, {})

    assert x_saw == [True]  # Z was enriched while X's fetch blocked
    assert all(t is not threading.current_thread() for t in fetch_threads.values())
    assert sorted(fetch_threads) == sorted(ids)
    assert result["failed"] == 3


def test_every_db_access_runs_on_the_main_thread(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 3)
    matched, raw_ok, raw_fail = ids
    seen, fetch_threads = [], []
    daemon.db = _ThreadRecordingDb(daemon.db, seen)

    def enrich_single(entry, *args):
        if int(entry["id"]) == matched:
            return matched, {"title": "Enriched", "doi": "10.1/enriched"}, {"status": "matched"}
        return int(entry["id"]), None, {"status": "no_match"}

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        fetch_threads.append(threading.current_thread())
        if ref["title"] != "P1":
            return None, "", []
        path = tmp_path / f"raw.pdf{part_suffix}"
        path.write_bytes(b"%PDF")
        return {"downloaded_file": str(path), "download_source": "mock"}, "abc", []

    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    mod.patch("download_ref", download)

    main = threading.current_thread()
    seen.clear()
    result = daemon.do_enrich(None, 3, 2, {})

    names = {name for name, _ in seen}
    assert {"claim_enrich_batch", "apply_enriched_metadata", "enqueue_for_download",
            "mark_raw_work_downloaded", "mark_metadata_failed"} <= names
    assert [name for name, t in seen if t is not main] == []
    assert len(fetch_threads) == 2 and all(t is not main for t in fetch_threads)
    assert sorted(r["action"] for r in result["results"]) == [
        "downloaded_after_enrich_failure", "failed_enrichment", "queued"]
    assert _row(tmp_path, raw_ok)[2] == "downloaded"
    assert sorted(p.name for p in tmp_path.glob("*.pdf.part-*")) == []  # the stage was discarded


def test_no_more_than_the_cap_run_at_once(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 6)
    lock = threading.Lock()
    active, peak = [0], [0]
    first_two = threading.Barrier(2, timeout=WAIT_CAP)
    started = []

    def enrich_single(entry, *args):
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
            started.append(int(entry["id"]))
            index = len(started)
        if index <= 2:
            first_two.wait()  # both first items run at the same time
        return int(entry["id"]), None, {"status": "no_match"}

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        with lock:
            active[0] -= 1  # the item ends with its fetch
        return None, "", []

    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    mod.patch("download_ref", download)

    result = daemon.do_enrich(None, 6, 8, {})

    assert peak[0] == 2
    assert sorted(started) == sorted(ids) and result["processed"] == 6


def test_a_latch_between_fetch_and_record_writes_nothing_and_discards_the_stage(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")
    (wid,) = ids
    staged = []
    before = _row(tmp_path, wid)

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        path = tmp_path / f"raw.pdf{part_suffix}"
        path.write_bytes(b"%PDF")
        staged.append(path)
        daemon._latch_running_items()  # a watchdog wins after the fetch, before its record
        return {"downloaded_file": str(path), "download_source": "mock"}, "abc", []

    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    mod.patch("download_ref", download)

    result = daemon.do_enrich(None, 1, 2, {})

    assert result["results"] == [] and result["failed"] == 0
    assert before[0] == "pending"
    after = _row(tmp_path, wid)
    assert after[:2] == ("in_progress", daemon.worker_id)  # claim kept for start-up recovery
    assert after[2] == before[2]  # nothing recorded for the download
    assert staged and not any(p.exists() for p in staged)
    assert sorted(p.name for p in tmp_path.glob("*.pdf*")) == []


def test_the_yield_query_runs_before_the_refill_and_the_rest_are_released_unstarted(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 4)
    first, second, third, fourth = ids
    order = []
    yield_asked = threading.Event()
    # Jobs the predicate must not count: no corpus, not pending, not a download.
    daemon.db.conn.executemany(
        "INSERT INTO pipeline_jobs (corpus_id, job_type, status) VALUES (?, ?, ?)",
        [(None, "download", "pending"), (5, "download", "running"), (5, "enrich", "pending")],
    )
    daemon.db.conn.commit()
    real_query = type(daemon)._has_pending_corpus_download_jobs
    second_saw = []
    real_fail = daemon.db.mark_metadata_failed

    def mark_failed(work_id, *args, **kwargs):
        out = real_fail(work_id, *args, **kwargs)
        order.append(("recorded", work_id))
        if work_id == first:
            daemon.enqueue_job(5, "download", {})  # a corpus download job arrives after the first completes
        return out

    def pending_downloads():
        answer = real_query(daemon)  # the real query against the temp DB
        order.append(("yield_query", answer))
        yield_asked.set()
        return answer

    def enrich_single(entry, *args):
        wid = int(entry["id"])
        order.append(("enrich", wid))
        if wid == second:
            second_saw.append(yield_asked.wait(WAIT_CAP))
        return wid, None, {"status": "no_match"}

    monkeypatch.setattr(daemon.db, "mark_metadata_failed", mark_failed)
    monkeypatch.setattr(daemon, "_has_pending_corpus_download_jobs", pending_downloads)
    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    mod.patch("download_ref", _no_download)

    result = daemon.do_enrich(None, 4, 2, {})

    assert second_saw == [True]  # the yield query ran before the second item completed
    assert order.index(("yield_query", True)) > order.index(("recorded", first))
    assert ("enrich", third) not in order and ("enrich", fourth) not in order
    assert sorted(w for kind, *rest in order if kind == "enrich" for w in rest) == [first, second]
    assert [o for o in order if o[0] == "yield_query"] == [("yield_query", True)]
    assert result["deferred"] is True and result["deferred_reason"] == "pending_download"
    assert result["remaining_pending_work_ids"] == [third, fourth]
    for wid in (third, fourth):
        assert _row(tmp_path, wid)[:2] == ("pending", None)


def test_the_decoy_jobs_alone_do_not_yield(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 3)
    daemon.db.conn.executemany(
        "INSERT INTO pipeline_jobs (corpus_id, job_type, status) VALUES (?, ?, ?)",
        [(None, "download", "pending"), (5, "download", "running"), (5, "enrich", "pending")],
    )
    daemon.db.conn.commit()
    monkeypatch.setattr(daemon, "_has_pending_corpus_download_jobs",
                        lambda: type(daemon)._has_pending_corpus_download_jobs(daemon))
    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    mod.patch("download_ref", _no_download)

    result = daemon.do_enrich(None, 3, 2, {})

    assert result["deferred"] is False and result["processed"] == 3


# --- staged files and the watchdog latch (fix round 1) ---------------------------------------

def test_a_fetch_that_raises_after_staging_leaves_no_file(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")
    (wid,) = ids
    staged = []

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        path = tmp_path / f"raw.pdf{part_suffix}"
        path.write_bytes(b"%PDF")
        staged.append(path)
        ref["downloaded_file"] = str(path)  # as the enhancer records it before it finishes
        raise RuntimeError("parser blew up")

    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    mod.patch("download_ref", download)

    result = daemon.do_enrich(None, 1, 2, {})

    assert result["results"][0]["raw_download"]["failure_category"] == "enhancer_exception"
    assert staged and not any(p.exists() for p in staged)
    assert sorted(p.name for p in tmp_path.glob("*.pdf*")) == []


def test_a_thread_start_failure_in_the_initial_fill_strands_no_accepted_pdf(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 2)
    staged = []
    real_executor = type(daemon).do_enrich.__globals__["ThreadPoolExecutor"]

    class _SecondStartFails(real_executor):
        submitted = 0

        def submit(self, *args, **kwargs):
            _SecondStartFails.submitted += 1
            if _SecondStartFails.submitted == 2:
                raise RuntimeError("can't start new thread")
            return super().submit(*args, **kwargs)

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        path = tmp_path / f"raw.pdf{part_suffix}"
        path.write_bytes(b"%PDF")
        staged.append(path)
        return {"downloaded_file": str(path), "download_source": "mock"}, "abc", []

    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    mod.patch("download_ref", download)
    mod.patch("ThreadPoolExecutor", _SecondStartFails)

    with pytest.raises(RuntimeError, match="can't start new thread"):
        daemon.do_enrich(None, 2, 2, {})

    assert len(staged) == 1 and not staged[0].exists()
    assert sorted(p.name for p in tmp_path.glob("*.pdf*")) == []


def test_a_latch_during_the_yield_query_submits_nothing_more(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 4)
    submitted = []
    real_executor = type(daemon).do_enrich.__globals__["ThreadPoolExecutor"]

    class _Recording(real_executor):
        def submit(self, fn, *args, **kwargs):
            submitted.append(int(args[0]["id"]))
            return super().submit(fn, *args, **kwargs)

    def pending_downloads():
        daemon._latch_running_items()  # the watchdog wins while the yield query runs
        return False

    mod.patch("ThreadPoolExecutor", _Recording)
    monkeypatch.setattr(daemon, "_has_pending_corpus_download_jobs", pending_downloads)
    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    mod.patch("download_ref", _no_download)

    result = daemon.do_enrich(None, 4, 2, {})

    assert submitted == ids[:2]  # the refill after the yield query re-checked the latch
    assert result["deferred"] is False and result["remaining_pending_work_ids"] == []
    for wid in ids[2:]:
        assert _row(tmp_path, wid)[:2] == ("in_progress", daemon.worker_id)  # kept for start-up recovery


class _LatchOnRead(tuple):
    """A pool result whose unpacking on the main thread is where the watchdog wins."""

    latch = None

    def __iter__(self):
        type(self).latch()
        return super().__iter__()


def test_a_latch_between_completion_and_record_writes_nothing(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")
    (wid,) = ids
    staged = []
    real_task = daemon._enrich_then_fetch
    _LatchOnRead.latch = daemon._latch_running_items

    def task(entry, *args):
        return _LatchOnRead(real_task(entry, *args))

    def download(enhancer, ref, download_dir, *, part_suffix=None):
        path = tmp_path / f"raw.pdf{part_suffix}"
        path.write_bytes(b"%PDF")
        staged.append(path)
        return {"downloaded_file": str(path), "download_source": "mock"}, "abc", []

    monkeypatch.setattr(daemon, "_enrich_then_fetch", task)
    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    mod.patch("download_ref", download)
    before = _row(tmp_path, wid)

    result = daemon.do_enrich(None, 1, 2, {})

    assert result["results"] == [] and result["processed"] == 0
    after = _row(tmp_path, wid)
    assert after[:2] == ("in_progress", daemon.worker_id) and after[2] == before[2]
    assert staged and not any(p.exists() for p in staged)


def test_an_empty_enrichment_error_is_still_reported(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")

    def enrich_single(entry, *args):
        raise RuntimeError()

    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    mod.patch("download_ref", _no_download)

    result = daemon.do_enrich(None, 1, 2, {})

    assert result["errors"] == [""]


# --- an exception in the raw-download half (final review, SFH 2) ------------------------------

def _raise_in_fetch(daemon, monkeypatch):
    def fetch(entry):
        raise KeyError("downloaded_file")

    monkeypatch.setattr(daemon, "_raw_download_fetch", fetch)


def test_a_fetch_half_exception_keeps_the_enrich_outcome_and_records_fetch_exception(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")
    (wid,) = ids
    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    _raise_in_fetch(daemon, monkeypatch)
    logged = []
    mod.patch("log", logged.append)

    enriched, meta, error, fetched = daemon._enrich_then_fetch({"id": wid}, False, False, 0, 0, 0, 0)

    assert (enriched, meta, error) == (None, {"status": "no_match"}, None)
    assert fetched == {
        "pending_work_id": wid,
        "action": "raw_download_failed",
        "failure_category": "fetch_exception",
        "failure_detail": "KeyError: 'downloaded_file'",
    }
    assert any("Traceback" in line and "KeyError" in line for line in logged)


def test_a_fetch_half_exception_is_no_enrichment_error_in_the_batch(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")
    (wid,) = ids
    monkeypatch.setattr(daemon, "_enrich_single", lambda entry, *a: (int(entry["id"]), None, {"status": "no_match"}))
    _raise_in_fetch(daemon, monkeypatch)
    mod.patch("log", lambda msg: None)

    result = daemon.do_enrich(None, 1, 2, {})

    # The no-match enrichment is recorded as before; the fetch failure is the raw download's.
    assert result["errors"] == []
    (entry,) = result["results"]
    assert entry["action"] == "failed_enrichment"
    assert entry["raw_download"]["failure_category"] == "fetch_exception"
    assert entry["raw_download"]["failure_detail"] == "KeyError: 'downloaded_file'"


def test_a_fetch_half_exception_keeps_the_enrich_half_error(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")
    (wid,) = ids

    def enrich_single(entry, *args):
        raise RuntimeError("openalex down")

    monkeypatch.setattr(daemon, "_enrich_single", enrich_single)
    _raise_in_fetch(daemon, monkeypatch)
    mod.patch("log", lambda msg: None)

    enriched, meta, error, fetched = daemon._enrich_then_fetch({"id": wid}, False, False, 0, 0, 0, 0)

    assert (enriched, meta, error) == (None, {"status": "api_error"}, "openalex down")
    assert fetched["failure_category"] == "fetch_exception"


def test_an_escaped_task_exception_logs_its_type_and_traceback(tmp_path, monkeypatch):
    mod, daemon, ids = _setup(monkeypatch, tmp_path, 1, in_flight="1")

    def boom(entry, *args):
        raise AttributeError("no such field")

    monkeypatch.setattr(daemon, "_enrich_then_fetch", boom)
    logged = []
    mod.patch("log", logged.append)

    result = daemon.do_enrich(None, 1, 2, {})

    assert result["errors"] == ["no such field"]
    assert any("AttributeError" in line and "Traceback" in line for line in logged)


# --- one eduVPN connect per expiry across parallel fallbacks (new_dl) --------------------------

def test_parallel_vpn_checks_run_the_connect_command_once(monkeypatch):
    from dl_lit import new_dl

    enhancer = object.__new__(new_dl.BibliographyEnhancer)
    enhancer.proxies = {"https": "http://proxy.invalid:1"}
    enhancer.vpn_enforce_eduvpn = True
    enhancer.vpn_status_cmd = "status"
    enhancer.vpn_connect_cmd = "connect"
    enhancer.vpn_status_timeout_seconds = 2
    enhancer.vpn_connect_timeout_seconds = 5
    enhancer.vpn_status_cache_ttl_seconds = 60
    enhancer._vpn_status_cache_until = 0.0
    enhancer._vpn_status_cache_value = False
    enhancer._vpn_warned_missing_status_cmd = False

    real_lock = new_dl._VPN_STATUS_LOCK
    contended = threading.Event()

    class _WatchedLock:
        def __enter__(self):
            if not real_lock.acquire(blocking=False):
                contended.set()  # the second thread now waits for the held connect
                real_lock.acquire()
            return self

        def __exit__(self, *exc):
            real_lock.release()
            return False

    monkeypatch.setattr(new_dl, "_VPN_STATUS_LOCK", _WatchedLock())
    calls, connected, held_saw = [], [False], []

    def run(command, timeout_seconds):
        calls.append(command)
        if command == "connect":
            held_saw.append(contended.wait(WAIT_CAP))  # held until the other thread is waiting
            connected[0] = True
            return True, ""
        return True, "Currently connected" if connected[0] else "Not connected"

    monkeypatch.setattr(enhancer, "_run_shell_cmd", run)
    answers = []
    threads = [threading.Thread(target=lambda: answers.append(enhancer._is_eduvpn_connected())) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(WAIT_CAP * 2)

    assert calls.count("connect") == 1
    assert held_saw == [True]
    assert answers == [True, True]
