"""PyMuPDF is not thread-safe: every fitz use in validate_pdf runs under one module lock (PY-08).

A fake ``fitz`` records how many threads are inside ``fitz.open`` at once. Thread A is held
inside; thread B is released only once it has reached the lock (or, without a lock, once it is
inside ``fitz.open`` too). Events order the threads; each wait has a cap only so that a
regression fails instead of hanging.
"""
import threading

from dl_lit import pdf_downloader
from dl_lit.pdf_downloader import PDFDownloader
from dl_lit.utils import ServiceRateLimiter

WAIT_CAP = 5  # seconds; a regression fails on the counts it leaves, never on elapsed time
PDF = b"%PDF-1.4\n%%EOF\n"


class _Doc:
    is_encrypted = False
    page_count = 3

    def __init__(self, exit_hook):
        self._exit_hook = exit_hook

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._exit_hook()
        return False


class _FakeFitz:
    class FileDataError(Exception):
        pass

    def __init__(self, on_enter):
        self._on_enter = on_enter
        self._lock = threading.Lock()
        self.inside = 0
        self.max_inside = 0

    def open(self, *, stream, filetype):
        with self._lock:
            self.inside += 1
            self.max_inside = max(self.max_inside, self.inside)
        self._on_enter()

        def leave():
            with self._lock:
                self.inside -= 1

        return _Doc(leave)


class _ProbeLock:
    """A real lock that reports when thread B arrives at it."""

    def __init__(self, arrived, who):
        self._lock = threading.Lock()
        self._arrived, self._who = arrived, who

    def __enter__(self):
        if threading.current_thread() is self._who.get("b"):
            self._arrived.set()
        self._lock.acquire()
        return self

    def __exit__(self, *exc):
        self._lock.release()
        return False


def test_two_threads_never_overlap_inside_fitz(tmp_path, monkeypatch):
    a_inside, release_a, b_progress = threading.Event(), threading.Event(), threading.Event()
    who = {}

    def on_enter():
        if threading.current_thread() is who["a"]:
            a_inside.set()
            release_a.wait(WAIT_CAP)
        else:
            b_progress.set()  # without a lock, B gets here while A is still inside

    fake = _FakeFitz(on_enter)
    monkeypatch.setattr(pdf_downloader, "fitz", fake, raising=False)
    monkeypatch.setattr(pdf_downloader, "PYMUPDF_AVAILABLE", True)
    monkeypatch.setattr(pdf_downloader, "_FITZ_LOCK", _ProbeLock(b_progress, who), raising=False)
    downloader = PDFDownloader(tmp_path, ServiceRateLimiter({}))
    results = {}

    def validate(name):
        results[name] = downloader.validate_pdf(PDF)

    who["a"] = threading.Thread(target=validate, args=("a",))
    who["b"] = threading.Thread(target=validate, args=("b",))
    who["a"].start()
    assert a_inside.wait(WAIT_CAP)
    who["b"].start()
    assert b_progress.wait(WAIT_CAP)  # B is at the lock (or, unlocked, inside fitz)
    release_a.set()
    who["a"].join(WAIT_CAP)
    who["b"].join(WAIT_CAP)

    assert results == {"a": True, "b": True}
    assert fake.max_inside == 1
