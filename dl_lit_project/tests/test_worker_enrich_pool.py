"""The enrich worker refills one pool; pool threads do network work only (PY-08, spec D10).

The fakes replace the enrichment lookup and ``download_ref`` (no network) and record the thread
of every ``DatabaseManager`` access. Events order the items; each wait has a cap only so that a
regression fails instead of hanging, and every assertion is on order, counts or threads.
"""
import sqlite3
import threading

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
    download_pending = [False]
    yield_asked = threading.Event()
    second_saw = []
    real_fail = daemon.db.mark_metadata_failed

    def mark_failed(work_id, *args, **kwargs):
        out = real_fail(work_id, *args, **kwargs)
        order.append(("recorded", work_id))
        if work_id == first:
            download_pending[0] = True  # a download job arrives after the first item completes
        return out

    def pending_downloads():
        order.append(("yield_query",))
        yield_asked.set()
        return download_pending[0]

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
    assert order.index(("yield_query",)) > order.index(("recorded", first))
    assert ("enrich", third) not in order and ("enrich", fourth) not in order
    assert sorted(w for kind, *rest in order if kind == "enrich" for w in rest) == [first, second]
    assert order.count(("yield_query",)) == 1
    assert result["deferred"] is True and result["deferred_reason"] == "pending_download"
    assert result["remaining_pending_work_ids"] == [third, fourth]
    for wid in (third, fourth):
        assert _row(tmp_path, wid)[:2] == ("pending", None)
