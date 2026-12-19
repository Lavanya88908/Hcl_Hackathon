"""Gold owns the transaction on a dedicated, non-autocommit connection."""
import argparse
import json
import os
import re
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from .loader import COLUMNS, ContractError, connect, read_batch, stage

BATCHES = ("DAY1", "DAY2", "DAY3")


def initialize(connection):
    sql = Path(__file__).resolve().parents[2] / "sql"
    try:
        with closing(connection.cursor()) as cursor:
            for name in ("01_create_tables", "02_load_dimensions", "03_incremental_facts",
                         "04_kpi_views", "05_reconciliation"):
                path = sql / (name + ".sql")
                for statement in re.split(r"(?im)^GO\s*$", path.read_text(encoding="utf8")):
                    if statement.strip():
                        cursor.execute(statement)
                        while cursor.nextset():
                            pass
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def audit(cursor, run, batch, started, tables, error=None):
    for target in COLUMNS:
        if target not in tables and not error:
            continue
        n = len(tables.get(target, []))
        predicate = "is_deleted=0" if target.startswith("Fact_") else (
            target[4:].lower() + "_key<>-1"
        )
        cursor.execute(
            f"""INSERT gold.Audit(run_id,batch_id,target,started_at,received,status,
                rejected,ended_at,error_message,active_count)
                SELECT ?,?,?,?,?,?,?,CASE WHEN ?=1 THEN SYSUTCDATETIME() END,?,COUNT_BIG(*)
                FROM gold.{target} WHERE {predicate}""",
            run, batch, target, started, n, "FAILED" if error else "RUNNING",
            n if error else 0, int(bool(error)), error,
        )


def preserve(cursor, run, originals, details, failure=None):
    for target, raw in originals.items():
        rows = details.get(target, [])
        if failure or rows:
            cursor.execute(
                """INSERT gold.Rejection(run_id,target,reason,row_details,original_parquet)
                   VALUES (?,?,?,?,?)""",
                run, target, failure or "Rejected CDC changes", json.dumps(rows), raw,
            )


def load_gold_batch(batch_id, storage, connection):
    if batch_id not in BATCHES or connection.autocommit:
        raise ValueError("Use DAY1, DAY2 or DAY3 and autocommit=False")
    run = str(uuid4())
    started = datetime.now(timezone.utc).replace(tzinfo=None)
    tables = {}
    originals = {}
    details = {}
    phase = "checkpoint"
    try:
        # Fast path for archived Silver files. Recheck under lock after reading.
        with closing(connection.cursor()) as cursor:
            loaded = cursor.execute(
                "SELECT 1 FROM gold.Batch WHERE batch_id=?", batch_id
            ).fetchone()
        connection.rollback()
        if loaded:
            return "SKIPPED"
        phase = "Silver input"
        read_batch(batch_id, storage, tables, originals)
        with closing(connection.cursor()) as cursor:
            phase = "batch order"
            cursor.execute("SET XACT_ABORT ON; SET NOCOUNT ON;")
            # Serialize the three batch checkpoints, including an empty ledger.
            done = {r[0] for r in cursor.execute(
                "SELECT batch_id FROM gold.Batch WITH (TABLOCKX,HOLDLOCK)"
            )}
            if batch_id in done:
                connection.rollback()
                return "SKIPPED"
            if done != set(BATCHES[:BATCHES.index(batch_id)]):
                raise ValueError("Load batches in DAY1, DAY2, DAY3 order")
            phase = "staging"
            audit(cursor, run, batch_id, started, tables)
            stage(cursor, batch_id, tables)
            for phase in ("LoadDimensions", "LoadFacts", "Reconcile"):
                args = (run,) if phase == "Reconcile" else (batch_id, run)
                cursor.execute(f"EXEC gold.{phase} " + ",".join("?" for _ in args), *args)
                while cursor.nextset():
                    pass
                if phase == "LoadFacts":
                    for target, payload in cursor.execute("EXEC gold.RejectedChanges ?", batch_id):
                        details[target] = json.loads(payload)
                    for target, count in cursor.execute(
                        "SELECT target,rejected FROM gold.Audit WHERE run_id=?", run
                    ):
                        if len(details.get(target, [])) != count:
                            raise ContractError(f"{target} rejection count mismatch")
            if cursor.execute(
                """SELECT TOP 1 target FROM gold.v_Reconciliation
                   WHERE run_id=? AND (row_difference<>0 OR net_difference<>0)""", run
            ).fetchone():
                raise ContractError("Silver and Gold counts or net revenue differ")
            phase = "rejection archive"
            preserve(cursor, run, originals, details)
            cursor.execute("INSERT gold.Batch(batch_id,run_id) VALUES (?,?)", batch_id, run)
        connection.commit()
        return "SUCCESS"
    except Exception as exc:
        connection.rollback()
        # Do not persist raw driver diagnostics, connection strings or row values.
        reason = f"{phase}: {type(exc).__name__}"
        if isinstance(exc, ContractError):
            reason = f"{phase}: {exc}"[:500]
        if exc.args and re.fullmatch("[A-Z0-9]{5}", str(exc.args[0])):
            reason += f" SQLSTATE {exc.args[0]}"
        try:
            with closing(connection.cursor()) as cursor:
                audit(cursor, run, batch_id, started, tables, reason)
                preserve(cursor, run, originals, details, reason)
            connection.commit()
        except Exception as audit_error:
            connection.rollback()
            raise RuntimeError(f"{reason}; failure audit unavailable") from audit_error
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("init", *BATCHES))
    action = parser.parse_args().action
    if "GOLD_AZURE_DATABASE" in os.environ:
        from .azure_env import configure_azure
        configure_azure(require_storage=action != "init")
    with closing(connect()) as connection:
        if action == "init":
            initialize(connection)
        else:
            from src.common.storage import storage_from_env
            print(load_gold_batch(action, storage_from_env(), connection))


if __name__ == "__main__":
    main()
