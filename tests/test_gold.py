"""Synthetic Silver fixtures for Gold contract, shared storage and SQL tests."""
import json
import os
import unittest
from datetime import date, datetime
from decimal import Decimal
from io import BytesIO
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pyodbc

from src.gold.loader import COLUMNS, local_connection, read_batch
from src.gold.pipeline import initialize, load_gold_batch


class Silver:
    def __init__(self):
        self.files = {}
        self.put(1, "dim_date", [dict(date_key=20260101, full_date=date(2026, 1, 1),
                 day=1, month=1, quarter=1, year=2026, week=1, day_name="Thursday")])
        self.put(1, "dim_vehicle", [dict(vin=vin(i), model_code="X", model_name="Car",
                 variant="A", engine_type="E", fuel_type="F", model_year=2026)
                 for i in range(1, 21)])
        self.put(1, "dim_plant", [dict(plant_code="P", plant_name="Factory", city="A",
                 state="B", country="C", daily_capacity_units=100)])
        self.put(1, "dim_dealer", [dealer("D")])
        self.put(1, "dim_defect", [dict(defect_code="NONE", defect_category="None",
                 severity="None", defect_description="No Defect")])
        self.put(1, "production_changes", [production(1, i) for i in range(1, 19)])
        self.put(1, "sales_changes", [sale(1, i) for i in range(1, 14)])
        self.put(2, "production_changes", [production(2, 19), production(2, 20),
                                          production(2, 6, "UPDATE")])
        self.put(2, "sales_changes", [sale(2, 14), sale(2, 15), sale(2, 5, "UPDATE"),
                                     sale(2, 8, "DELETE")])
        self.put(3, "production_changes", [production(3, 20, "UPDATE"),
                 production(3, 12, "UPDATE"), production(3, 18, "DELETE")])
        self.put(3, "sales_changes", [sale(3, 16), sale(3, 17), sale(3, 14, "UPDATE"),
                                     sale(3, 10, "DELETE")])

    def put(self, day, name, rows):
        stream = BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), stream)
        self.files[f"silver/DAY{day}/{name}.parquet"] = stream.getvalue()
        root = f"silver/DAY{day}/"
        self.files[root + "manifest.json"] = json.dumps({
            "batch_id": f"DAY{day}", "status": "SUCCESS",
            "outputs": [p for p in self.files if p.startswith(root) and p.endswith(".parquet")],
        }).encode()

    def exists(self, path):
        return path in self.files

    def read_bytes(self, path):
        return self.files[path]


def vin(i):
    return f"TEST{i:013d}"


def dealer(code):
    return dict(dealer_code=code, dealer_name="Shop", region="N", city="A", state="B")


def change(day, i, operation):
    return dict(batch_id=f"DAY{day}", change_timestamp=datetime(2026, 2, day),
                operation=operation, vin=vin(i))


def production(day, i, operation="INSERT"):
    return dict(**change(day, i, operation), production_order_id=f"P{i}", plant_code="P",
                completion_date=date(2026, 1, 1), units_produced=1, actual_hours=day + 0.5,
                rework_hours=0, defect_count=0, primary_defect_code="NONE",
                first_pass_flag=int(day > 1), inspection_available=day > 1)


def sale(day, i, operation="INSERT"):
    return dict(**change(day, i, operation), invoice_id=f"I{i}", invoice_line_no=1,
                dealer_code="LATE" if i == 1 else "D", invoice_date=date(2026, 1, 1),
                units_sold=1, gross_amount=Decimal("100.50"), discount_amount=day,
                net_sales_amount=Decimal("100.50")-day, currency="INR")


class Contract(unittest.TestCase):
    def test_reordered_fields_and_precision(self):
        store = Silver()
        row = dict(sale(2, 14), gross_amount=Decimal("100.1234"),
                   net_sales_amount=Decimal("98.1234"))
        store.put(2, "sales_changes", [dict(reversed(list(row.items())))])
        tables = {}
        read_batch("DAY2", store, tables)
        self.assertEqual(tables["Fact_Sales"], [row])
        self.assertEqual(list(tables["Fact_Sales"][0]), COLUMNS["Fact_Sales"].split())

    def test_read_three_batches(self):
        store = Silver()
        for day, expected in enumerate([(7, 18, 13), (2, 3, 4), (2, 3, 4)], 1):
            tables = {}
            read_batch(f"DAY{day}", store, tables)
            self.assertEqual((len(tables), len(tables["Fact_Production"]),
                              len(tables["Fact_Sales"])), expected)

    def test_missing_column(self):
        store = Silver()
        store.put(1, "sales_changes", [{"vin": "x"}])
        with self.assertRaisesRegex(ValueError, "missing columns"):
            read_batch("DAY1", store, {})

    def test_wrong_batch(self):
        store = Silver()
        store.put(2, "sales_changes", [sale(1, 1)])
        with self.assertRaisesRegex(ValueError, "Mismatched"):
            read_batch("DAY2", store, {})

    def test_missing_manifest(self):
        store = Silver()
        del store.files["silver/DAY1/manifest.json"]
        with self.assertRaises(KeyError):
            read_batch("DAY1", store, {})


class SharedStorage(unittest.TestCase):
    """Exercise the team's adapter without opening a SQL connection."""

    def test_local_publications(self):
        from src.common.storage import LocalStorage, storage_from_env

        source = Silver()
        source.put(1, "dim_defect", [
            dict(defect_code=code, defect_category=None, severity=None, defect_description=None)
            for code in ("UNKNOWN", "NONE", "PAINT")
        ])
        with TemporaryDirectory() as root, patch.dict(os.environ, {
            "STORAGE_MODE": "local", "LOCAL_STORAGE_ROOT": root
        }):
            storage = storage_from_env()
            self.assertIsInstance(storage, LocalStorage)
            for path, payload in source.files.items():
                storage.write_bytes(path, payload)
            self.assertCountEqual(storage.list_paths("silver"), source.files.keys())
            storage.write_bytes("silver/DAY2/dim_plant.parquet", b"unpublished")
            for batch in ("DAY1", "DAY2", "DAY3"):
                tables = {}
                read_batch(batch, storage, tables)
                self.assertEqual(tables["Fact_Sales"][0]["batch_id"], batch)
                if batch == "DAY1":
                    self.assertEqual([(r["defect_code"], r["defect_description"])
                                      for r in tables["Dim_Defect"]],
                                     [("NONE", "No Defect"), ("PAINT", None)])
                else:
                    self.assertEqual(set(tables), {"Fact_Production", "Fact_Sales"})
            for path, payload in source.files.items():
                self.assertEqual(storage.read_bytes(path), payload)

    def test_azure_adapter_reads_only_published_gold_inputs(self):
        from src.common.storage import AzureBlobStorage, storage_from_env

        source = Silver()
        with patch.dict(os.environ, {
            "STORAGE_MODE": "azure", "AZURE_STORAGE_CONTAINER": "manufacturing",
            "AZURE_STORAGE_CONNECTION_STRING": "offline-only",
        }), patch("azure.storage.blob.BlobServiceClient.from_connection_string") as client:
            storage = storage_from_env()
            self.assertIsInstance(storage, AzureBlobStorage)
            client.return_value.get_container_client.assert_called_once_with("manufacturing")
            container = client.return_value.get_container_client.return_value
            container.get_blob_client.return_value.exists.return_value = True
            container.download_blob.side_effect = lambda path: Mock(readall=lambda: source.read_bytes(path))
            tables = {}
            read_batch("DAY2", storage, tables)
            self.assertEqual(len(tables["Fact_Production"]), 3)
            self.assertEqual([c.args[0] for c in container.download_blob.call_args_list],
                             ["silver/DAY2/manifest.json", "silver/DAY2/production_changes.parquet",
                              "silver/DAY2/sales_changes.parquet"])
            container.upload_blob.assert_not_called()

    def test_publication_guards(self):
        for change in ({"status": "FAILED"}, {"status": "IN_PROGRESS"}, {"outputs": []},
                       {"batch_id": "DAY1"}, {"totals": {"rejected": 1}},
                       {"late_references": [{"field": "dealer_code"}]}):
            with self.subTest(change=change):
                source = Silver()
                path = "silver/DAY2/manifest.json"
                source.files[path] = json.dumps({**json.loads(source.files[path]), **change}).encode()
                with self.assertRaises(ValueError):
                    read_batch("DAY2", source, {})

    def test_missing_published_file(self):
        source = Silver()
        del source.files["silver/DAY2/sales_changes.parquet"]
        with self.assertRaisesRegex(ValueError, "listed but unavailable"):
            read_batch("DAY2", source, {})


@unittest.skipUnless(os.getenv("GOLD_TEST_LOCAL") == "1", "local SQLEXPRESS opt-in")
class Integration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Release connections before dropping each disposable database.
        pyodbc.pooling = False

    def setUp(self):
        name = "GoldTest_" + uuid4().hex
        admin = local_connection("master", autocommit=True)
        self.addCleanup(admin.close)
        admin.execute("CREATE DATABASE " + name)
        self.addCleanup(admin.execute, "DROP DATABASE " + name)
        self.db = local_connection(name)
        self.addCleanup(self.db.close)
        initialize(self.db)
        self.db.execute("CREATE USER TestReviewer WITHOUT LOGIN")
        self.db.execute("ALTER ROLE gold_reviewer ADD MEMBER TestReviewer")
        self.db.commit()
        self.store = Silver()

    def query(self, sql):
        return [tuple(r) for r in self.db.execute(sql)]

    def review(self, sql):
        self.db.execute("EXECUTE AS USER='TestReviewer'")
        try:
            return self.query(sql)
        finally:
            self.db.execute("REVERT")

    def test_private_rejection_access(self):
        self.store.files["silver/DAY1/dim_date.parquet"] = b"synthetic invalid file"
        with self.assertRaisesRegex(ValueError, "unreadable Parquet"):
            self.load(1)
        self.db.execute("CREATE USER TestReader WITHOUT LOGIN")
        self.db.execute("ALTER ROLE db_datareader ADD MEMBER TestReader")
        self.db.execute("CREATE USER TestCustodian WITHOUT LOGIN")
        self.db.execute("ALTER ROLE gold_custodian ADD MEMBER TestCustodian")
        self.db.commit()
        count = "SELECT COUNT(*) FROM gold.Rejection"
        self.assertEqual(self.review(count), [(1,)])
        self.assertEqual(self.review("""SELECT
            HAS_PERMS_BY_NAME('gold.Rejection','OBJECT','UPDATE'),
            HAS_PERMS_BY_NAME('gold.Rejection','OBJECT','DELETE')"""), [(0, 0)])
        self.db.execute("EXECUTE AS USER='TestReader'")
        try:
            self.assertEqual(self.query(count), [(0,)])
        finally:
            self.db.execute("REVERT")
        self.db.execute("GRANT SELECT ON gold.Rejection TO TestReviewer")
        self.db.execute("ALTER ROLE gold_reviewer DROP MEMBER TestReviewer")
        self.assertEqual(self.review(count), [(0,)])
        self.db.execute("EXECUTE AS USER='TestCustodian'")
        try:
            self.assertEqual(self.query(
                "SELECT HAS_PERMS_BY_NAME('gold.Rejection','OBJECT','SELECT')"), [(0,)])
            self.db.execute("DELETE FROM gold.Rejection")
        finally:
            self.db.execute("REVERT")
        self.db.execute("ALTER ROLE gold_reviewer ADD MEMBER TestReviewer")
        self.assertEqual(self.review(count), [(0,)])
        self.assertTrue(self.query("SELECT 1 FROM gold.Audit WHERE status='FAILED'"))

    def load(self, day):
        return load_gold_batch(f"DAY{day}", self.store, self.db)

    def test_sql_contract(self):
        tables = self.query("""SELECT name FROM sys.tables WHERE schema_id=SCHEMA_ID('gold')""")
        self.assertEqual({t for t, in tables}, set(COLUMNS) | {
            "Audit", "Batch", "Reconciliation", "Rejection"})
        dimensions = {"Date": "full_date", "Vehicle": "vin", "Plant": "plant_code",
                      "Dealer": "dealer_code", "Defect": "defect_code"}
        keys = self.query("""SELECT t.name,i.is_primary_key,
            STRING_AGG(c.name,',') WITHIN GROUP (ORDER BY k.key_ordinal)
            FROM sys.tables t JOIN sys.indexes i ON t.object_id=i.object_id
            JOIN sys.index_columns k ON i.object_id=k.object_id AND i.index_id=k.index_id
            JOIN sys.columns c ON c.object_id=k.object_id AND c.column_id=k.column_id
            WHERE t.schema_id=SCHEMA_ID('gold') AND i.is_unique=1 AND k.key_ordinal>0
            GROUP BY t.name,i.is_primary_key,i.index_id""")
        for dim, natural in dimensions.items():
            self.assertIn(("Dim_"+dim, True, dim.lower()+"_key"), keys)
            self.assertIn(("Dim_"+dim, False, natural), keys)
        self.assertIn(("Fact_Production", True, "production_order_id,vin"), keys)
        self.assertIn(("Fact_Sales", True, "invoice_id,invoice_line_no"), keys)
        refs = self.query("""SELECT OBJECT_NAME(parent_object_id),OBJECT_NAME(referenced_object_id)
            FROM sys.foreign_keys WHERE schema_id=SCHEMA_ID('gold') AND is_disabled=0
            AND is_not_trusted=0 AND OBJECT_NAME(parent_object_id) LIKE 'Fact[_]%'""")
        self.assertCountEqual(refs, [("Fact_Production", "Dim_"+d) for d in
                              ("Date","Vehicle","Plant","Defect")] +
                              [("Fact_Sales", "Dim_"+d) for d in ("Date","Vehicle","Dealer")])
        for target, names in COLUMNS.items():
            actual = self.query(f"""SELECT name FROM sys.columns
                WHERE object_id=OBJECT_ID('stg.{target}') ORDER BY column_id""")
            prefix = ["batch_id"] if target.startswith("Dim_") else []
            self.assertEqual([c for c, in actual], prefix + names.split())
        for schema in ("stg", "gold"):
            measures = self.query(f"""SELECT name,precision,scale FROM sys.columns
                WHERE object_id IN (OBJECT_ID('{schema}.Fact_Sales'),
                OBJECT_ID('{schema}.Fact_Production')) AND TYPE_NAME(user_type_id)='decimal'""")
            self.assertCountEqual(measures, [(c, 16, 4) for c in ("actual_hours","rework_hours")]
                                  + [(c, 19, 4) for c in ("gross_amount","discount_amount","net_sales_amount")])

    def test_missing_measures_and_kpi_values(self):
        missing = dict(production(1, 1), rework_hours=None, defect_count=None, first_pass_flag=None)
        self.store.put(1, "production_changes", [missing])
        self.store.put(1, "sales_changes", [dict(sale(1, 1), invoice_date=date(2026, 1, 4),
            gross_amount=Decimal("200.0000"), discount_amount=Decimal("12.3456"),
            net_sales_amount=Decimal("187.6544"))])
        self.load(1)
        self.assertEqual(self.query("SELECT inspection_available,rework_hours,defect_count,"
                                    "first_pass_flag,defect_key FROM gold.Fact_Production"),
                         [(0, 0, 0, 0, -1)])
        self.assertEqual(self.query("SELECT average_manufacturing_hours,inspection_coverage_pct,"
                                    "first_pass_yield_pct FROM gold.v_ProductionKPI"),
                         [(Decimal("1.5"), 0, None)])
        self.assertEqual(self.query("SELECT average_selling_price,discount_rate_pct FROM gold.v_SalesKPI"),
                         [(Decimal("187.6544"), Decimal("6.1728"))])
        self.assertEqual(self.query("SELECT lead_days FROM gold.v_LeadTime"), [(3,)])

    def test_full_sequence(self):
        self.store.put(2, "dim_dealer", [dealer("LATE")])
        for day, counts in enumerate([(18, 13), (20, 14), (19, 15)], 1):
            self.assertEqual(self.load(day), "SUCCESS")
            actual = self.query("""SELECT
                (SELECT COUNT(*) FROM gold.Fact_Production WHERE is_deleted=0),
                (SELECT COUNT(*) FROM gold.Fact_Sales WHERE is_deleted=0)""")
            print(f"DAY{day} active production/sales {actual}", flush=True)
            self.assertEqual(actual, [counts])
            self.assertEqual(self.query("SELECT COUNT(*) FROM gold.v_LeadTime"), [(counts[1],)])
            self.assertEqual(self.query("SELECT COUNT(*) FROM gold.Fact_Sales WHERE dealer_key=-1"),
                             [(int(day == 1),)])
            if day == 1:
                self.assertEqual(self.query("SELECT first_pass_yield_pct, defects_per_100_vehicles,"
                                            " rework_hours_per_vehicle FROM gold.v_ProductionKPI"),
                                 [(None, None, None)])
        initialize(self.db)
        self.assertEqual(self.query("SELECT batch_id FROM gold.Batch ORDER BY batch_id"),
                         [("DAY1",), ("DAY2",), ("DAY3",)])
        self.assertEqual(self.query("""SELECT batch_id,target,inserted_count,updated_count,
            deleted_count,active_count FROM gold.v_CDC WHERE target LIKE 'Fact[_]%'
            AND status='SUCCESS' ORDER BY batch_id,target"""), [
                ("DAY1","Fact_Production",18,0,0,18), ("DAY1","Fact_Sales",13,0,0,13),
                ("DAY2","Fact_Production",2,1,0,20), ("DAY2","Fact_Sales",2,1,1,14),
                ("DAY3","Fact_Production",0,2,1,19), ("DAY3","Fact_Sales",2,1,1,15)])
        self.store.files.clear()
        for day in (3, 1, 2):
            self.assertEqual(self.load(day), "SKIPPED")
        self.assertEqual(self.query("SELECT * FROM gold.v_Reconciliation WHERE row_difference<>0"
                                    " OR net_difference<>0"), [])
        self.assertEqual(self.query("SELECT COUNT(*) FROM gold.Reconciliation"), [(6,)])
        self.assertEqual(self.query("SELECT * FROM gold.v_CDC WHERE unaccounted<>0 OR rejected<>0"), [])
        self.assertEqual(self.query("SELECT inserted_count,updated_count,deleted_count FROM gold.v_CDC"
                                    " WHERE target='Fact_Sales' AND batch_id='DAY3'"), [(2, 1, 1)])
        self.assertEqual(self.query("SELECT production_volume,inspected_orders,first_pass_yield_pct"
                                    " FROM gold.v_ProductionKPI"), [(19, 4, 100)])
        totals = self.query("SELECT SUM(vehicles_sold),SUM(net_revenue) FROM gold.v_SalesKPI")
        print("Synthetic DAY3 sales totals", totals, flush=True)
        self.assertEqual(totals, [(15, Decimal("1484.50"))])

    def test_coverage_returns_and_zero_denominators(self):
        inspected = dict(production(1, 1), inspection_available=True, first_pass_flag=0,
                         defect_count=2, primary_defect_code="PAINT", rework_hours=3)
        zero = dict(production(1, 3), units_produced=0, plant_code="OTHER")
        self.store.put(1, "production_changes", [inspected, production(1, 2), zero])
        returned = dict(sale(1, 1), invoice_id="R1", invoice_date=date(2026, 1, 2),
                        units_sold=-1, gross_amount=Decimal("-100.50"), discount_amount=-1,
                        net_sales_amount=Decimal("-99.50"))
        self.store.put(1, "sales_changes", [sale(1, 1), returned])
        self.load(1)
        self.assertEqual(self.query("SELECT * FROM gold.v_LeadTime"), [])
        self.assertEqual(self.query("SELECT vehicles_sold,net_revenue,discount_rate_pct,"
                                    "average_selling_price FROM gold.v_SalesKPI"),
                         [(0, 0, None, Decimal("99.50"))])
        self.assertEqual(self.query("SELECT inspection_coverage_pct,first_pass_yield_pct,"
                                    "defects_per_100_vehicles,defects_per_100_inspected,"
                                    "rework_hours_per_vehicle FROM gold.v_ProductionKPI "
                                    "WHERE plant_code='P'"), [(50, 0, 100, 200, Decimal("1.5"))])
        self.assertEqual(self.query("SELECT average_manufacturing_hours FROM gold.v_ProductionKPI "
                                    "WHERE plant_code='OTHER'"), [(None,)])

    def test_retry_and_order(self):
        with self.assertRaises(ValueError):
            self.load(2)
        self.load(1)
        self.db.execute("""CREATE TRIGGER gold.TestRollback ON gold.Fact_Sales AFTER INSERT
                           AS BEGIN THROW 51050,'Injected failure',1; END""")
        self.db.commit()
        with self.assertRaises(pyodbc.Error):
            self.load(2)
        self.assertEqual(self.query("SELECT COUNT(*) FROM gold.Fact_Production"), [(18,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM stg.Fact_Sales WHERE batch_id='DAY2'"), [(0,)])
        self.assertTrue(self.query("SELECT * FROM gold.Audit WHERE status='FAILED' AND error_message LIKE 'LoadFacts%'"))
        self.db.execute("DROP TRIGGER gold.TestRollback")
        self.db.commit()
        self.assertEqual(self.load(2), "SUCCESS")

    def test_stale_and_duplicates(self):
        self.load(1)
        old = sale(2, 1, "UPDATE")
        old["change_timestamp"] = datetime(2025, 1, 1)
        first = sale(2, 14)
        first["change_timestamp"] = datetime(2026, 2, 1)
        self.store.put(2, "sales_changes", [old, first, sale(2, 14)])
        self.load(2)
        self.assertEqual(self.query("SELECT batch_id FROM gold.Fact_Sales WHERE invoice_id='I1'"),
                         [("DAY1",)])
        self.assertEqual(self.query("SELECT rejected FROM gold.Audit WHERE batch_id='DAY2'"
                                    " AND target='Fact_Sales'"), [(2,)])
        [(details, raw)] = self.review("SELECT row_details,original_parquet FROM gold.Rejection")
        self.assertEqual(raw, self.store.read_bytes("silver/DAY2/sales_changes.parquet"))
        self.assertCountEqual([(r["invoice_id"], r["reason"]) for r in json.loads(details)],
                              [("I1", "Stale or equal timestamp"), ("I14", "Superseded within batch")])

    def test_invalid_inspection_preserved_after_corrected_retry(self):
        self.load(1)
        path = "silver/DAY2/production_changes.parquet"
        valid = self.store.read_bytes(path)
        self.store.put(2, "production_changes", [
            production(2, 19), dict(production(2, 20), rework_hours=None)])
        original = self.store.read_bytes(path)
        with self.assertRaisesRegex(ValueError, "Incomplete inspection measures"):
            self.load(2)
        self.assertEqual(self.query("SELECT batch_id FROM gold.Batch"), [("DAY1",)])
        self.store.files[path] = valid
        self.assertEqual(self.load(2), "SUCCESS")
        [(reason, raw)] = self.review("SELECT reason,original_parquet FROM gold.Rejection "
                                    "WHERE target='Fact_Production'")
        self.assertIn("Fact_Production row 2: Incomplete inspection measures", reason)
        self.assertEqual(raw, original)
        self.assertIsNone(pq.ParquetFile(BytesIO(raw)).read().to_pylist()[1]["rework_hours"])

    def test_unmatched_update_blocks_checkpoint(self):
        self.load(1)
        self.store.put(2, "sales_changes", [sale(2, 17, "UPDATE")])
        with self.assertRaisesRegex(ValueError, "net revenue differ"):
            self.load(2)
        self.assertEqual(self.query("SELECT batch_id FROM gold.Batch"), [("DAY1",)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM gold.Fact_Production"), [(18,)])
        [(details, raw)] = self.review("SELECT row_details,original_parquet FROM gold.Rejection "
                                     "WHERE target='Fact_Sales'")
        self.assertEqual(json.loads(details)[0]["reason"], "No matching fact")
        self.assertEqual(raw, self.store.read_bytes("silver/DAY2/sales_changes.parquet"))

    def test_corrupt_parquet_preserves_bytes(self):
        self.store.files["silver/DAY1/dim_date.parquet"] = b"invalid parquet"
        with self.assertRaisesRegex(ValueError, "unreadable Parquet"):
            self.load(1)
        self.assertEqual(self.review("SELECT original_parquet FROM gold.Rejection"),
                         [(b"invalid parquet",)])
        self.assertFalse(self.query("SELECT * FROM gold.Batch"))
