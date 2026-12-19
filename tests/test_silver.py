"""In-memory storage only. Set SILVER_TEST_ZIP to exercise the private inputs."""
import csv
import hashlib
import json
import os
import sys
import unittest
import zipfile
from datetime import date, datetime
from decimal import Decimal
from io import BytesIO, StringIO
from pathlib import Path
from unittest.mock import Mock, patch

import azure.functions as func
import pyarrow.parquet as pq

import function_app
from src.silver.pipeline import BATCHES, BatchConflict, Sources, transform_batch
from src.silver.validation import quality, sale, timestamp


class Memory:
    def __init__(self):
        self.data = {}
        self.writes = []

    def read_bytes(self, path):
        return self.data[path]

    def exists(self, path):
        return path in self.data

    def write_bytes(self, path, data):
        self.writes.append(path)
        self.data[path] = data

    def list_paths(self, prefix):
        return [p for p in self.data if p.startswith(prefix)]

    def rows(self, path):
        return pq.read_table(BytesIO(self.data["silver/" + path + ".parquet"])).to_pylist()


def supplied(path):
    store = Memory()
    with zipfile.ZipFile(path) as archive:
        for i, batch in enumerate(BATCHES, 1):
            prefix = f"bronze/{batch}/"
            store.data[prefix + "manifest.json"] = json.dumps({"batch_id": batch}).encode()
            for name in archive.namelist():
                if f"Source Files Day {i}/" in name and name.endswith(".csv"):
                    store.data[prefix + Path(name).name] = archive.read(name)
    return store


class UnitTests(unittest.TestCase):
    def test_original_csv_in_quarantine(self):
        header = "Order ID,Note\r\n"
        original = ' A ,"quoted, text\r\nsecond ""line"""\r\n'
        malformed = 'B,extra,value\n'
        source = Sources({"orders.csv": (header + original + malformed).encode()})

        def invalid(row):
            raise ValueError("invalid order")

        self.assertEqual(source.select("orders.csv", ("order_id",), invalid), [])
        first, second = source.rejects
        self.assertEqual(first["raw_csv"], original)
        self.assertEqual(first["record"]["order_id"], " A ")
        self.assertEqual(first["reason"], "invalid order")
        self.assertEqual((first["line"], first["end_line"]), (2, 3))
        self.assertEqual(second["raw_csv"], malformed)
        self.assertEqual(second["reason"], "wrong field count")

    def test_quality(self):
        self.assertEqual(quality({}), dict(defect_count=0, first_pass_flag=0, rework_hours=0,
                                           inspection_available=0, primary_defect_code="UNKNOWN"))
        self.assertEqual(quality({"defect_count": "0"})["inspection_available"], 1)

    def test_amounts_and_timestamp(self):
        with self.assertRaisesRegex(ValueError, "sales amounts"):
            sale(dict(gross_amount="10", discount_amount="2", net_sales_amount="7"), False)
        with self.assertRaises(ValueError):
            timestamp({"ts": "2026-02-30T00:00:00"}, "ts")

    def test_http(self):
        def post(body):
            return function_app.transform(func.HttpRequest("POST", "/api/transform", body=body))
        self.assertEqual(post(b"{}").status_code, 400)
        self.assertEqual(post(b"garbage").status_code, 400)
        stub = Mock()
        with patch.dict(sys.modules, {"src.common.storage": stub}), \
                patch.object(function_app, "transform_batch", return_value={"status": "SUCCESS"}) as run:
            self.assertEqual(post(b'{"batch_id":"DAY1"}').status_code, 200)
            run.assert_called_once_with("DAY1", stub.storage_from_env.return_value)

    def test_order_and_tombstone(self):
        from src.silver.transform import facts
        row = dict(invoice_id="X", invoice_line_no="1", vin="A"*17, dealer_code="D",
                   invoice_date="2026-01-01", units_sold="1", currency="INR",
                   gross_amount="10", discount_amount="1", net_sales_amount="9",
                   batch_id="DAY3", change_timestamp="2026-01-02T00:00:00", operation="INSERT")

        def select(name, keys, parse, latest):
            return [parse(row)]

        with self.assertRaisesRegex(ValueError, "outdated"):
            facts("DAY3", "sales", select, {}, [], {("X", 1): datetime(2026, 1, 3)}, [])


@unittest.skipUnless(os.getenv("SILVER_TEST_ZIP"), "Set SILVER_TEST_ZIP for private fixture")
class SuppliedTests(unittest.TestCase):
    def setUp(self):
        self.store = supplied(os.environ["SILVER_TEST_ZIP"])

    def source(self, batch, name):
        data = self.store.read_bytes(f"bronze/{batch}/{name}.csv")
        return list(csv.DictReader(StringIO(data.decode("utf-8-sig"), newline="")))

    def test_dimensions_and_defaults(self):
        transform_batch("DAY1", self.store)
        schemas = {
            "date": "date_key full_date day month quarter year week day_name",
            "vehicle": "vin model_code variant engine_type fuel_type model_year model_name",
            "plant": "plant_code plant_name city state country daily_capacity_units",
            "dealer": "dealer_code dealer_name region city state",
            "defect": "defect_code defect_category severity defect_description",
        }
        for dim, fields in schemas.items():
            rows = self.store.rows("DAY1/dim_" + dim)
            self.assertEqual(list(rows[0]), fields.split())
            self.assertEqual(len({r[fields.split()[0]] for r in rows}), len(rows))
        models = {r["model_code"]: r["model_name"] for r in self.source("DAY1", "model_catalog")}
        for vehicle in self.store.rows("DAY1/dim_vehicle"):
            self.assertEqual(vehicle["model_name"], models[vehicle["model_code"]])
        for row in self.store.rows("DAY1/dim_defect"):
            self.assertTrue(all(v is None for k, v in row.items() if k != "defect_code"))
        for path in ("state/production", "production_changes"):
            for row in self.store.rows("DAY1/" + path):
                self.assertEqual((row["defect_count"], row["rework_hours"], row["first_pass_flag"],
                                  row["inspection_available"], row["primary_defect_code"]),
                                 (0, 0, 0, 0, "UNKNOWN"))

    def test_event_contract_and_state(self):
        columns = {
            "production": ("batch_id change_timestamp operation production_order_id vin plant_code "
                           "completion_date units_produced actual_hours rework_hours defect_count "
                           "primary_defect_code first_pass_flag inspection_available"),
            "sales": ("batch_id change_timestamp operation invoice_id invoice_line_no vin dealer_code "
                      "invoice_date units_sold gross_amount discount_amount net_sales_amount currency"),
        }
        keys = {"production": ("production_order_id", "vin"), "sales": ("invoice_id", "invoice_line_no")}
        previous = {}
        for batch in BATCHES:
            transform_batch(batch, self.store)
            for kind, fields in columns.items():
                events = self.store.rows(f"{batch}/{kind}_changes")
                self.assertEqual(list(events[0]), fields.split())
                rows = self.store.rows(f"{batch}/state/{kind}")

                def key(row):
                    return tuple(row[k] for k in keys[kind])

                current = {key(r): r for r in rows}
                self.assertEqual(len(current), len(rows))
                if batch == "DAY1":
                    self.assertEqual({key(r) for r in events},
                                     {k for k, r in current.items() if r.get("status") != "IN PROGRESS"})
                    previous[kind] = current
                    continue
                source = self.source(batch, f"fact_{kind}_{batch.lower()}_incremental")
                self.assertEqual(len(events), len(source))
                expected = previous[kind].copy()
                if batch == "DAY2" and kind == "production":
                    pending = {k for k, r in expected.items() if r["status"] == "IN PROGRESS"}
                    self.assertEqual(pending, {key(e) for e in events if e["operation"] == "INSERT"})
                    for k in pending:
                        self.assertEqual(current[k]["status"], "COMPLETED")
                for event, raw in zip(events, source):
                    for field, value in raw.items():
                        actual = event[field]
                        if isinstance(actual, (date, datetime)):
                            actual = actual.isoformat()
                        elif isinstance(actual, (int, float, Decimal)):
                            actual, value = Decimal(str(actual)), Decimal(value)
                        self.assertEqual(actual, value, (batch, kind, field))
                    if kind == "production":
                        self.assertEqual(event["inspection_available"], 1)
                    if event["operation"] == "DELETE":
                        del expected[key(event)]
                    else:
                        expected[key(event)] = event
                self.assertEqual(current.keys(), expected.keys())
                for k, row in expected.items():
                    for field in fields.split():
                        self.assertEqual(current[k][field], row[field])
                previous[kind] = current

    def test_http_publication_and_replay(self):
        adapter = Mock()
        adapter.storage_from_env.return_value = self.store
        with patch.dict(sys.modules, {"src.common.storage": adapter}):
            for batch in BATCHES:
                body = json.dumps({"batch_id": batch}).encode()
                request = func.HttpRequest("POST", "/api/transform", body=body)
                response = function_app.transform(request)
                self.assertEqual(response.status_code, 200)
                manifest = json.loads(response.get_body())
                self.assertEqual(manifest, json.loads(self.store.read_bytes(f"silver/{batch}/manifest.json")))
                self.assertEqual(manifest["status"], "SUCCESS")
                hashes = {Path(p).name: hashlib.sha256(self.store.read_bytes(p)).hexdigest()
                          for p in self.store.list_paths(f"bronze/{batch}/") if p.endswith(".csv")}
                self.assertEqual(manifest["source_hashes"], hashes)
                self.assertEqual(set(manifest["outputs"]),
                                 {p for p in self.store.list_paths(f"silver/{batch}/") if p.endswith(".parquet")})
        self.store.writes.clear()
        for batch in BATCHES:
            transform_batch(batch, self.store)
        self.assertFalse(self.store.writes)

    def test_three_batches(self):
        store = self.store
        for batch, completed, sales in zip(BATCHES, (18, 20, 19), (13, 14, 15)):
            result = transform_batch(batch, store)
            self.assertEqual(store.writes[-1], f"silver/{batch}/manifest.json")
            self.assertEqual(result["totals"]["rejected"], 0, store.list_paths("quarantine"))
            self.assertFalse(result["late_references"])
            orders = store.rows(batch + "/state/production")
            invoices = store.rows(batch + "/state/sales")
            self.assertEqual(len(orders), 20 if batch != "DAY3" else 19)
            self.assertEqual(sum(r["status"] == "COMPLETED" for r in orders), completed)
            self.assertEqual(len(invoices), sales)
            print(batch, result["active"], result["operations"])
        self.assertEqual(len(store.rows("DAY1/dim_vehicle")), 20)
        self.assertTrue(all(r["model_name"] for r in store.rows("DAY1/dim_vehicle")))
        self.assertEqual({r["defect_code"] for r in store.rows("DAY1/dim_defect")},
                         {"NONE", "UNKNOWN", "PAINT"})
        first = store.rows("DAY1/production_changes")
        self.assertEqual(len(first), 18)
        self.assertTrue(all(r["inspection_available"] == 0 and r["primary_defect_code"] == "UNKNOWN"
                            and r["operation"] == "INSERT" for r in first))
        self.assertEqual(len(store.rows("DAY1/sales_changes")), 13)
        second = store.rows("DAY2/production_changes")
        self.assertEqual(sum(r["operation"] == "INSERT" for r in second), 2)
        self.assertTrue(all(r["inspection_available"] == 1 for r in second))
        third = store.rows("DAY3/production_changes")
        self.assertEqual(sum(r["operation"] == "DELETE" for r in third), 1)
        self.assertEqual(max(r["defect_count"] for r in third), 2)
        self.assertEqual(sum(r["operation"] == "DELETE" for r in store.rows("DAY3/sales_changes")), 1)
        store.writes.clear()
        transform_batch("DAY1", store)
        store.data["bronze/DAY2/fact_sales_day2_incremental.csv"] += b"\n"
        with self.assertRaises(BatchConflict):
            transform_batch("DAY2", store)
        self.assertFalse(store.writes)

    def test_bad_records(self):
        store = self.store
        path = "bronze/DAY1/dealer_sales.csv"
        row = store.data[path].splitlines()[1].split(b",")
        store.data[path] += b"\n" + b",".join(row) + b"\n"
        row[2] = b"bad"
        store.data[path] += b",".join(row) + b"\n"
        result = transform_batch("DAY1", store)
        self.assertEqual(result["totals"]["duplicates"], 1)
        self.assertEqual(result["totals"]["rejected"], 2)
        self.assertIn(b"invalid vin", store.data["quarantine/DAY1/rejections.jsonl"])
        rejected = [json.loads(line) for line in store.data["quarantine/DAY1/rejections.jsonl"].splitlines()]
        self.assertEqual(rejected[1]["raw_csv"].encode(), b",".join(row) + b"\n")
        self.assertEqual(rejected[1]["record"]["vin"], "bad")
        self.assertEqual(rejected[1]["reason"], "invalid vin")
        self.assertEqual(rejected[0]["raw_csv"].strip(), store.data[path].splitlines()[1].decode())

    def test_cdc(self):
        store = self.store
        with self.assertRaises(FileNotFoundError):
            transform_batch("DAY2", store)
        transform_batch("DAY1", store)
        path = "bronze/DAY2/fact_sales_day2_incremental.csv"
        lines = [x.split(b",") for x in store.data[path].splitlines() if x]
        newer = lines[1].copy()
        newer[1], newer[6] = b"2026-12-16T19:00:00", b"LATE"
        lines.append(newer)
        lines[3][1] = b"2001-01-01T01:00:00"
        lines[4][2] = b"BAD"
        store.data[path] = b"\n".join(b",".join(x) for x in lines)
        result = transform_batch("DAY2", store)
        self.assertEqual(result["totals"]["duplicates"], 1)
        self.assertEqual(result["totals"]["rejected"], 3)
        self.assertEqual(result["late_references"][0]["value"], "LATE")
        self.assertIn(b"outdated", store.data["quarantine/DAY2/rejections.jsonl"])
        self.assertIn(b"invalid operation", store.data["quarantine/DAY2/rejections.jsonl"])
        rejects = [json.loads(line) for line in store.data["quarantine/DAY2/rejections.jsonl"].splitlines()]
        displaced = next(r for r in rejects if r["reason"] == "superseded business key")
        self.assertEqual(displaced["raw_csv"].encode(), b",".join(lines[1]) + b"\n")

    def test_failure_before_manifest(self):
        store = self.store
        with patch.object(store, "write_bytes", side_effect=OSError):
            with self.assertRaises(OSError):
                transform_batch("DAY1", store)
        self.assertFalse(store.exists("silver/DAY1/manifest.json"))
