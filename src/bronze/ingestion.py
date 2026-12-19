"""Raw CSV ingestion. Contents are copied byte-for-byte; no business transforms occur."""
from __future__ import annotations
import csv, hashlib, json, logging
from datetime import datetime, timezone
from pathlib import Path

LOG = logging.getLogger(__name__)
REQUIRED = {
    "DAY1": {"calendar.csv", "dealer_master.csv", "dealer_sales.csv", "model_catalog.csv", "plant_master.csv", "production_orders_cdc.csv", "vehicle_master.csv"},
    "DAY2": {"fact_production_day2_incremental.csv", "fact_sales_day2_incremental.csv"},
    "DAY3": {"fact_production_day3_incremental.csv", "fact_sales_day3_incremental.csv"},
}

def _csv_info(path: Path):
    with path.open("rb") as fh: data = fh.read()
    try:
        text = data.decode("utf-8-sig")
        rows = list(csv.reader(text.splitlines()))
    except (UnicodeDecodeError, csv.Error) as exc: raise ValueError(f"Unreadable CSV: {path.name}") from exc
    if not rows or not rows[0] or any(not h.strip() for h in rows[0]): raise ValueError(f"Invalid CSV header: {path.name}")
    return data, len(rows) - 1, hashlib.sha256(data).hexdigest()

def ingest_batch(batch_id, source_dir, storage):
    batch_id = str(batch_id).upper()
    if batch_id not in REQUIRED: raise ValueError(f"Unsupported batch ID: {batch_id}")
    source = Path(source_dir)
    if not source.is_dir(): raise FileNotFoundError(source)
    files = sorted(p for p in source.iterdir() if p.is_file() and p.suffix.lower() == ".csv")
    names = {p.name for p in files}
    missing = REQUIRED[batch_id] - names
    if missing: raise FileNotFoundError(f"{batch_id} missing required CSV files: {sorted(missing)}")
    infos = []
    for p in files:
        try:
            data, rows, digest = _csv_info(p)
        except ValueError as exc:
            # Preserve the original bytes and a human-readable reason for review.
            raw = p.read_bytes()
            quarantine = f"quarantine/{batch_id}/{p.name}"
            storage.write_bytes(quarantine, raw)
            storage.write_bytes(f"{quarantine}.reason.txt", str(exc).encode("utf-8"))
            LOG.error("Quarantined %s: %s", p.name, exc)
            raise
        infos.append({"filename": p.name, "sha256": digest, "size_bytes": len(data), "source_row_count": rows, "_data": data})
    manifest_path = f"bronze/{batch_id}/manifest.json"
    existing = json.loads(storage.read_bytes(manifest_path)) if storage.exists(manifest_path) else None
    hashes = {x["filename"]: x["sha256"] for x in infos}
    if existing:
        old = {x["filename"]: x["sha256"] for x in existing.get("files", [])}
        if existing.get("status") == "success" and old == hashes:
            LOG.info("Batch %s already ingested; safe no-op", batch_id); return existing
        raise FileExistsError(f"Successful batch {batch_id} exists with different files")
    started = datetime.now(timezone.utc).isoformat()
    try:
        for item in infos: storage.write_bytes(f"bronze/{batch_id}/{item['filename']}", item.pop("_data"))
        manifest = {"batch_id": batch_id, "status": "success", "ingestion_timestamp": started, "files": infos}
        storage.write_bytes(manifest_path, json.dumps(manifest, indent=2).encode())
        LOG.info("Ingested %s (%d files)", batch_id, len(infos)); return manifest
    except Exception:
        LOG.exception("Bronze ingestion failed for %s", batch_id)
        raise
