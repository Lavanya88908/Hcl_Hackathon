import json
from pathlib import Path
import pytest
from src.bronze.ingestion import ingest_batch
from src.common.storage import LocalStorage

def make_source(tmp_path):
    source = tmp_path / "src"; source.mkdir()
    for name in ("a.csv", "b.csv"): (source / name).write_text("id,value\n1,x\n", encoding="utf-8")
    return source

def test_copy_and_idempotency(tmp_path, monkeypatch):
    import src.bronze.ingestion as mod
    src = make_source(tmp_path); mod.REQUIRED["DAY2"] = {"a.csv", "b.csv"}
    store = LocalStorage(tmp_path / "lake")
    first = ingest_batch("DAY2", src, store); second = ingest_batch("DAY2", src, store)
    assert first == second
    assert store.read_bytes("bronze/DAY2/a.csv") == (src / "a.csv").read_bytes()
    assert json.loads(store.read_bytes("bronze/DAY2/manifest.json"))["status"] == "success"

def test_changed_retry_is_rejected(tmp_path):
    import src.bronze.ingestion as mod
    src = make_source(tmp_path); mod.REQUIRED["DAY2"] = {"a.csv", "b.csv"}
    store = LocalStorage(tmp_path / "lake")
    ingest_batch("DAY2", src, store)
    (src / "a.csv").write_text("id,value\n9,changed\n", encoding="utf-8")
    with pytest.raises(FileExistsError):
        ingest_batch("DAY2", src, store)

def test_missing_required_file_is_rejected(tmp_path):
    import src.bronze.ingestion as mod
    src = make_source(tmp_path); mod.REQUIRED["DAY2"] = {"a.csv", "b.csv", "missing.csv"}
    with pytest.raises(FileNotFoundError):
        ingest_batch("DAY2", src, LocalStorage(tmp_path / "lake"))

def test_invalid_csv_is_quarantined_with_reason(tmp_path):
    import src.bronze.ingestion as mod
    src = make_source(tmp_path); (src / "a.csv").write_bytes(b"\xff\xfe\x00")
    mod.REQUIRED["DAY2"] = {"a.csv", "b.csv"}
    store = LocalStorage(tmp_path / "lake")
    with pytest.raises(ValueError):
        ingest_batch("DAY2", src, store)
    assert store.read_bytes("quarantine/DAY2/a.csv") == (src / "a.csv").read_bytes()
    assert b"Unreadable CSV" in store.read_bytes("quarantine/DAY2/a.csv.reason.txt")
