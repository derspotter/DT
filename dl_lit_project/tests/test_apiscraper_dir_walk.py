import os

from dl_lit import APIscraper_v2 as scraper


def _pdf(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"%PDF-1.4\n%%EOF\n")
    return path


def test_list_input_pdfs_skips_symlinks_and_hidden_entries(tmp_path):
    outside = tmp_path / "outside"
    _pdf(outside / "b.pdf")
    _pdf(outside / "linked" / "c.pdf")

    root = tmp_path / "pages"
    a = _pdf(root / "a.pdf")
    os.symlink(outside / "b.pdf", root / "b.pdf")
    os.symlink(outside / "linked", root / "linkdir")
    _pdf(root / ".hidden.pdf")
    _pdf(root / ".cache" / "d.pdf")
    e = _pdf(root / "z" / "e.pdf")
    _pdf(root / "upper.PDF")

    assert scraper._list_input_pdfs(str(root)) == [str(a), str(e)]


def test_process_directory_uses_the_walk(monkeypatch, tmp_path):
    root = tmp_path / "pages"
    _pdf(root / "a.pdf")
    os.symlink(_pdf(tmp_path / "elsewhere.pdf"), root / "b.pdf")
    seen = []
    monkeypatch.setattr(scraper, "_list_input_pdfs", lambda input_dir: seen.append(input_dir) or [])
    scraper.process_directory_v2(str(root), db_manager=None)
    assert seen == [str(root)]
