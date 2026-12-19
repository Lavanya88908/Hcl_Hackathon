"""Silver orchestration over the team's byte storage interface."""
import csv
import hashlib
import io
import json
import re
from collections import Counter
from threading import Lock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .transform import DIMENSIONS, EVENTS, business_key, dimensions, facts

BATCHES = ("DAY1", "DAY2", "DAY3")
LOCK = Lock()
TYPES = {}
for dtype, names in [
    (pa.int64(), "date_key day month quarter year week model_year daily_capacity_units "
                 "units_produced defect_count first_pass_flag inspection_available invoice_line_no units_sold"),
    (pa.float64(), "standard_hours actual_hours rework_hours"),
    (pa.date32(), "full_date completion_date invoice_date"),
    (pa.timestamp("us"), "change_timestamp planned_start planned_completion actual_start actual_completion"),
    (pa.decimal128(18, 2), "gross_amount discount_amount net_sales_amount"),
]:
    TYPES.update(dict.fromkeys(names.split(), dtype))


class BatchConflict(Exception):
    """The requested batch would violate publication order or immutability."""


def parquet(rows, columns):
    schema = pa.schema([(k, TYPES.get(k, pa.string())) for k in columns.split()])
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buf, compression="snappy")
    return buf.getvalue()


class Sources:
    def __init__(self, files):
        self.files = files
        self.counts = {}
        self.rejects = []

    def select(self, name, keys, parse, latest=False):
        lines = io.StringIO(self.files[name].decode("utf-8-sig"), newline="").readlines()
        reader = csv.reader(lines, strict=True)
        header = next(reader, [])
        columns = [re.sub(r"\W+", "_", k.strip().lower()) for k in header]
        if not columns or len(set(columns)) != len(columns) or not all(columns):
            raise ValueError(f"invalid CSV header in {name}")
        required = set(keys)
        if latest:
            required.update(("operation", "change_timestamp", "batch_id"))
        if not required.issubset(columns):
            raise ValueError(f"missing key or CDC columns in {name}")
        counts = self.counts[name] = dict(input=0, accepted=0, rejected=0, duplicates=0)
        winners = {}

        def reject(span, raw, reason, duplicate=False):
            counts["rejected"] += 1
            counts["duplicates"] += int(duplicate)
            start, end = span
            self.rejects.append(dict(source=name, line=start + 1, end_line=end,
                                     raw_csv="".join(lines[start:end]), record=raw, reason=reason))

        # Keep the original physical lines even if a later CDC row displaces this one.
        end = reader.line_num
        for values in reader:
            line = (end, reader.line_num)
            end = reader.line_num
            if not values:
                continue
            counts["input"] += 1
            if len(values) != len(columns):
                reject(line, values, "wrong field count")
                continue
            raw = dict(zip(columns, values))
            row = {k: " ".join(v.split()) for k, v in raw.items()}
            try:
                result = parse(row)
            except ValueError as exc:
                reject(line, raw, str(exc))
                continue
            key = tuple(result[k] for k in keys)
            if key in winners:
                prior, old_line, old_raw = winners[key]
                if not latest or result["change_timestamp"] <= prior["change_timestamp"]:
                    reject(line, raw, "duplicate or superseded business key", True)
                    continue
                reject(old_line, old_raw, "superseded business key", True)
            winners[key] = result, line, raw
        counts["accepted"] = len(winners)
        return [item[0] for item in winners.values()]


def transform_batch(batch_id, storage):
    """Publish one immutable batch. Use a single writer across worker instances."""
    if batch_id not in BATCHES:
        raise ValueError("Expected DAY1, DAY2 or DAY3")
    with LOCK:
        return _publish(batch_id, storage)


def _publish(batch, storage):
    index = BATCHES.index(batch)
    root = f"silver/{batch}/"
    marker = root + "manifest.json"
    prefix = f"bronze/{batch}/"
    names = (["calendar.csv", "dealer_master.csv", "dealer_sales.csv", "model_catalog.csv",
              "plant_master.csv", "production_orders_cdc.csv", "vehicle_master.csv"]
             if not index else [f"fact_{k}_{batch.lower()}_incremental.csv" for k in EVENTS])

    def read(path):
        if not storage.exists(path):
            raise FileNotFoundError(path)
        return storage.read_bytes(path)

    def load(path):
        return pq.read_table(io.BytesIO(read(path))).to_pylist()

    def successful(path):
        manifest = json.loads(read(path))
        if manifest.get("status") != "SUCCESS" or not all(storage.exists(p) for p in manifest["outputs"]):
            raise BatchConflict("Incomplete Silver publication")
        return manifest

    bronze = json.loads(read(prefix + "manifest.json"))
    if not isinstance(bronze, dict) or bronze.get("batch_id", batch) != batch:
        raise BatchConflict("Invalid Bronze manifest")
    if str(bronze.get("status", "")).upper() in {"FAILED", "FAILURE", "IN_PROGRESS", "ERROR"}:
        raise BatchConflict("Bronze batch is not ready")
    files = {name: read(prefix + name) for name in names}
    hashes = {k: hashlib.sha256(v).hexdigest() for k, v in files.items()}
    if storage.exists(marker):
        existing = successful(marker)
        if hashes != existing["source_hashes"]:
            raise BatchConflict("Published batch has different source hashes")
        return existing
    if any(storage.exists(f"silver/{b}/manifest.json") for b in BATCHES[index + 1:]):
        raise BatchConflict("Cannot backfill beneath published batches")
    for prior in BATCHES[:index]:
        successful(f"silver/{prior}/manifest.json")

    sources = Sources(files)
    outputs = {}
    warnings = []
    if index:
        dims = {k: load(f"silver/DAY1/dim_{k}.parquet") for k in DIMENSIONS}
    else:
        dims = dimensions(sources.select)
        for k, columns in DIMENSIONS.items():
            outputs[root + f"dim_{k}.parquet"] = parquet(dims[k], columns)
    refs = {k: {row["full_date" if k == "date" else DIMENSIONS[k].split()[0]] for row in rows}
            for k, rows in dims.items()}

    active = {}
    operations = {}
    for kind, fields in EVENTS.items():
        previous, deleted = [], {}
        if index:
            previous = load(f"silver/{BATCHES[index-1]}/state/{kind}.parquet")
            # An active-only snapshot cannot guard against replay after deletion.
            for prior in BATCHES[1:index]:
                for event in load(f"silver/{prior}/{kind}_changes.parquet"):
                    if event["operation"] == "DELETE":
                        deleted[business_key(kind, event)] = event["change_timestamp"]
        events, state = facts(batch, kind, sources.select, refs, previous, deleted, warnings)
        columns = "batch_id change_timestamp operation " + fields
        outputs[root + f"{kind}_changes.parquet"] = parquet(events, columns)
        if kind == "production":
            columns += " status planned_start planned_completion actual_start actual_completion standard_hours"
            active["completed_production"] = sum(r["status"] == "COMPLETED" for r in state)
        outputs[root + f"state/{kind}.parquet"] = parquet(state, columns)
        active[kind] = len(state)
        operations[kind] = dict(Counter(r["operation"] for r in events))

    if sources.rejects:
        outputs[f"quarantine/{batch}/rejections.jsonl"] = b"".join(
            json.dumps(r).encode() + b"\n" for r in sources.rejects)
    totals = pd.DataFrame.from_dict(sources.counts, orient="index").sum().to_dict()
    manifest = dict(batch_id=batch, status="SUCCESS", source_hashes=hashes,
                    counts=sources.counts, totals=totals, operations=operations, active=active,
                    late_references=warnings, outputs=list(outputs))
    payload = json.dumps(manifest, indent=2).encode()
    for path, data in outputs.items():
        storage.write_bytes(path, data)
    storage.write_bytes(marker, payload)
    return manifest
