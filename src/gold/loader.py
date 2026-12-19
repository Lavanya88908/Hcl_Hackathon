"""Read only contract files. SQL identifiers come exclusively from this module."""
import json
import os
from datetime import datetime, timezone
from io import BytesIO

import pyarrow.parquet as pq
import pyodbc

META = "batch_id change_timestamp operation "
COLUMNS = {
    "Dim_Date": "date_key full_date day month quarter year week day_name",
    "Dim_Vehicle": "vin model_code model_name variant engine_type fuel_type model_year",
    "Dim_Plant": "plant_code plant_name city state country daily_capacity_units",
    "Dim_Dealer": "dealer_code dealer_name region city state",
    "Dim_Defect": "defect_code defect_category severity defect_description",
    "Fact_Production": META + (
        "production_order_id vin plant_code completion_date units_produced actual_hours "
        "rework_hours defect_count primary_defect_code first_pass_flag inspection_available"
    ),
    "Fact_Sales": META + (
        "invoice_id invoice_line_no vin dealer_code invoice_date units_sold "
        "gross_amount discount_amount net_sales_amount currency"
    ),
}
FILES = {
    "Fact_Production": "production_changes",
    "Fact_Sales": "sales_changes",
}


def connect():
    """Use a trusted deployment setting with TLS and certificate validation."""
    if os.getenv("GOLD_LOCAL_DATABASE"):
        return local_connection(os.environ["GOLD_LOCAL_DATABASE"])
    config = os.environ["GOLD_SQL_CONNECTION_STRING"]
    return pyodbc.connect(
        "Driver={ODBC Driver 18 for SQL Server};Encrypt=yes;TrustServerCertificate=no;"
        + config, autocommit=False, timeout=15
    )


def local_connection(database, *, autocommit=False):
    """Certificate exception restricted to the local Windows test instance."""
    if not database.isidentifier():
        raise ValueError("Expected a simple local SQL database name")
    return pyodbc.connect(
        r"Driver={ODBC Driver 18 for SQL Server};Server=.\SQLEXPRESS;"
        "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;"
        f"Database={database}", autocommit=autocommit, timeout=10
    )


def sql_value(value):
    if isinstance(value, datetime) and value.tzinfo:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


class ContractError(ValueError):
    """A diagnostic constructed from contract names, never raw row values."""


def read_batch(batch_id, storage, tables, originals=None):
    root = f"silver/{batch_id}/"
    manifest = json.loads(storage.read_bytes(root + "manifest.json"))
    if (not isinstance(manifest, dict) or manifest.get("batch_id") != batch_id
            or manifest.get("status") != "SUCCESS"):
        raise ContractError("Invalid Silver manifest")
    outputs = manifest.get("outputs")
    if not isinstance(outputs, list) or not all(isinstance(path, str) for path in outputs):
        raise ContractError("Invalid Silver output list")
    if manifest.get("late_references") or manifest.get("totals", {}).get("rejected", 0):
        raise ContractError("Silver exceptions require human review before loading")
    for target, spec in COLUMNS.items():
        path = root + FILES.get(target, target.lower()) + ".parquet"
        if path not in outputs:
            if batch_id != "DAY1" and target.startswith("Dim_"):
                continue
            raise ContractError(f"{target} missing from Silver publication")
        if not storage.exists(path):
            raise ContractError(f"{target} listed but unavailable")
        raw = storage.read_bytes(path)
        if originals is not None:
            originals[target] = raw
        try:
            table = pq.ParquetFile(BytesIO(raw)).read()
        except (ValueError, OSError) as exc:
            raise ContractError(f"{target} unreadable Parquet") from exc
        names = spec.split()
        missing = set(names).difference(table.column_names)
        if missing:
            tables[target] = table.to_pylist()
            raise ContractError(f"{target} missing columns: {sorted(missing)}")
        records = table.select(names).to_pylist()
        tables[target] = records
        if target == "Dim_Defect":
            # Silver publishes a placeholder for the existing Gold key -1.
            unknown = [r for r in records if r["defect_code"] == "UNKNOWN"]
            if len(unknown) > 1 or (unknown and any(unknown[0][k] is not None for k in names[1:])):
                raise ContractError("Unexpected reserved defect definition")
            if unknown:
                records.remove(unknown[0])
            for record in records:
                if record["defect_code"] == "NONE" and record["defect_description"] is None:
                    record["defect_description"] = "No Defect"
        for number, row in enumerate(records, 1):
            location = f"{target} row {number}"
            if "batch_id" in row and row["batch_id"] != batch_id:
                raise ContractError(f"{location}: Mismatched Silver batch")
            if "operation" in row and row["operation"] not in ("INSERT", "UPDATE", "DELETE"):
                raise ContractError(f"{location}: invalid CDC operation")
            if target == "Fact_Production":
                if row["inspection_available"] not in (True, False):
                    raise ContractError(f"{location}: Invalid inspection availability")
                if row["inspection_available"] and (
                    row["first_pass_flag"] not in (True, False)
                    or row["defect_count"] is None or row["rework_hours"] is None
                ):
                    raise ContractError(f"{location}: Incomplete inspection measures")


def stage(cursor, batch_id, tables):
    for target, records in tables.items():
        if not records:
            continue
        columns = COLUMNS[target].split()
        if target.startswith("Dim_"):
            columns.insert(0, "batch_id")
        fields = ",".join(f"[{name}]" for name in columns)
        params = ",".join("?" for _ in columns)
        cursor.executemany(
            f"INSERT INTO stg.{target} ({fields}) VALUES ({params})",
            [tuple(sql_value(row.get(name, batch_id)) for name in columns) for row in records],
        )
