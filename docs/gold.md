# Automobile manufacturing Gold warehouse

Gold reads Silver Parquet through the shared storage interface. Python binds values to typed staging tables with pyodbc. T-SQL resolves dimensions, applies changes and records reconciliations. The database must already exist. No Azure resources are created.

## Run locally

Use Python 3.10+, Microsoft ODBC Driver 18 for SQL Server and an existing empty project database. Run from the repository root in PowerShell. Use a dedicated environment and connection. The loader owns commit and rollback.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-gold-azure.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_gold*.py" -k Contract -k AzureSettings -k SharedStorage -v
```

The offline tests use the shared adapter with temporary local files and a mocked Blob client. They require no Azure or SQL connection. To run the separate synthetic integration suite on local Windows SQL Express, use an account allowed to create and drop test databases. It creates a unique disposable database for each integration test, executes the real SQL scripts and removes each test database.

```powershell
$env:GOLD_TEST_LOCAL = '1'
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_gold.py -v
Remove-Item Env:GOLD_TEST_LOCAL
```

For a persistent run, replace ManufacturingGold with your existing local database name. The local option uses Windows authentication on `.\SQLEXPRESS`, encryption and a local certificate trust exception. Initialization requires DDL permissions. It can run before the shared storage module arrives. It runs scripts 01 through 05 in order and supports reruns on this schema. It does not migrate incompatible existing tables.

```powershell
$env:GOLD_LOCAL_DATABASE = 'ManufacturingGold'
.\.venv\Scripts\python.exe -m src.gold.pipeline init
$env:STORAGE_MODE = 'local'
$env:LOCAL_STORAGE_ROOT = 'data/lake'
.\.venv\Scripts\python.exe -m src.gold.pipeline DAY1
.\.venv\Scripts\python.exe -m src.gold.pipeline DAY2
.\.venv\Scripts\python.exe -m src.gold.pipeline DAY3
```

Batch commands require Harshith's `src.common.storage.storage_from_env()` and Lavanya's files. Alternatively call `from src.gold.pipeline import load_gold_batch` and pass `load_gold_batch(batch_id, storage, connection)` a dedicated pyodbc connection with autocommit disabled. Return values are SUCCESS and SKIPPED. Failures raise exceptions. Close the connection after use.

For Azure SQL later, unset GOLD_LOCAL_DATABASE, which takes precedence. Inject GOLD_SQL_CONNECTION_STRING through trusted runtime configuration. For example, use `Server=tcp:<server>.database.windows.net,1433;Database=<database>;Authentication=ActiveDirectoryMsi;` on a host with an authorized managed identity. The loader supplies Driver 18, Encrypt=yes and TrustServerCertificate=no. For runtime access grant schema access, staging INSERT, SELECT on the checkpoint and target tables, INSERT on gold.Batch and gold.Audit, and EXECUTE on the load procedures with common object ownership. Use a separate deployment identity for DDL. Set STORAGE_MODE according to the shared adapter, AZURE_STORAGE_CONTAINER to manufacturing and supply AZURE_STORAGE_CONNECTION_STRING via secret configuration. Never commit local settings, connection strings, source files or generated data.

## Azure preparation without connecting

Target the existing logical server `hcl-carmfg-sql26.database.windows.net` in resource group `rg-car-manufacturing`. The project virtual environment uses `requirements-gold-azure.txt`, which includes Gold and the ADLS Gen2 Python SDK. The 64-bit Microsoft ODBC Driver 18 is a separate system dependency. Use a new private PowerShell session. Do not run pipeline commands or integration tests until deployment is confirmed complete and SQL execution is explicitly approved.

Verify the database name and authentication configuration in Azure before choosing a mode. Azure CLI sign-in alone does not grant SQL access. The opt-in helper requires an explicit GOLD_AZURE_AUTH. Use ActiveDirectoryInteractive only for a Windows operator with confirmed Microsoft Entra access, or ActiveDirectoryMsi only on an authorized identity host. For SQL authentication, leave GOLD_AZURE_DATABASE and GOLD_LOCAL_DATABASE unset and supply GOLD_SQL_CONNECTION_STRING through a private secret provider to the existing loader. Never put passwords on the command line. See [Microsoft's ODBC authentication guide](https://learn.microsoft.com/en-us/sql/connect/odbc/using-azure-active-directory).

```powershell
$env:GOLD_AZURE_DATABASE = Read-Host 'Deployed application database name'
$env:GOLD_AZURE_AUTH = Read-Host 'Authorized Entra authentication mode'
# Skip this prompt when an authorized secret provider already injected the variable.
if (-not $env:AZURE_STORAGE_CONNECTION_STRING) {
    $secret = Read-Host 'ADLS connection string' -AsSecureString
    try {
        $env:AZURE_STORAGE_CONNECTION_STRING = [System.Net.NetworkCredential]::new('', $secret).Password
    } finally {
        $secret.Dispose()
    }
}
& .\.venv\Scripts\python.exe -m src.gold.azure_env
```

This command checks configuration shape locally. It never authenticates or runs SQL. The helper sets STORAGE_MODE to azure, AZURE_STORAGE_CONTAINER to manufacturing and builds GOLD_SQL_CONNECTION_STRING inside the Python process. The pipeline CLI repeats that setup whenever GOLD_AZURE_DATABASE is present. The loader supplies TLS certificate validation and Driver 18. Without the opt-in variable, the existing local and custom connection modes are unchanged. The helper does not load .env files. Environment variables are plaintext in process memory and inherited by child processes. Never print them, commit them or send them through chat. Close the private session after use.

Schema initialization requires only the verified SQL target, network access and an authorized identity. It skips storage setup. The initialization identity needs permission to create schemas, roles, security policies and SQL objects. Use a separate restricted runtime identity. Script 01 creates the operational, staging and business tables, archive controls and reserved dimension members. Scripts 02 and 03 define dimension and fact procedures. Script 04 defines KPI views. Script 05 adds reconciliation and audit reporting. Before DAY1, confirm shared storage compatibility and actual Silver manifests and Parquet files. The CLI loads batches sequentially with dimension resolution before CDC and reconciliation before checkpointing.

## Silver boundary

Every `silver/{batch_id}/` needs manifest.json with a matching batch_id, status SUCCESS and an outputs array of container-relative paths. Both production_changes.parquet and sales_changes.parquet must be listed and available. The loader checks only the published Gold inputs, ignores unlisted files and never reads Silver state or quarantine payloads. Reported rejects or late references hold the batch for human review and upstream resolution. Confirm Silver publication with the owner before running Gold. The loader materializes one small hackathon batch at a time.

The loader maps columns by name. Silver's single UNKNOWN defect placeholder with null attributes is represented by the existing Gold key -1 and excluded from the staged dimension count. Gold retains the No Defect description for NONE when Silver supplies no description. The original Silver bytes remain unchanged.

DAY1 also needs dim_date.parquet, dim_vehicle.parquet, dim_plant.parquet, dim_dealer.parquet and dim_defect.parquet. See COLUMNS in src/gold/loader.py for exact lowercase names, including model_name, daily_capacity_units and defect_description. Later batches may include dimension files for backfill. Use UTC timestamps, typed dates and full change images, including the prior image on DELETE. DAY1 contains completed production orders and posted invoice lines as INSERTs. Gold does not infer completion from raw CSVs or transform inspection records.

## Schema and loading rules

| Gold table | Primary key | Natural identifier or grain |
|---|---|---|
| Dim_Date | date_key (YYYYMMDD) | full_date |
| Dim_Vehicle | vehicle_key | vin |
| Dim_Plant | plant_key | plant_code |
| Dim_Dealer | dealer_key | dealer_code |
| Dim_Defect | defect_key | defect_code |
| Fact_Production | production_order_id, vin | One production order and VIN |
| Fact_Sales | invoice_id, invoice_line_no | One invoice line |

Dimension natural keys are unique. Non-date dimension keys use integer identities. Dimensions use Type 1 updates. Each fact references date and vehicle. Production also references plant and defect, sales references dealer. Dates represent completion and invoicing respectively. Unmatched foreign keys use -1. UNKNOWN and date 0001-01-01 are reserved. NONE means verified no defect. An unavailable inspection always uses the unknown defect key. Natural identifiers remain on facts so gold.Backfill can repair unresolved keys after dimension upserts without changing measures. For arrivals after DAY3, load approved dimension corrections separately and execute gold.Backfill in the same transaction. Replaying an accepted batch skips all changes.

The seven stg tables retain successful Silver inputs. Keep this history for reconciliation. A transaction locks the gold.Batch ledger, checks DAY1 to DAY3 order, stages rows, loads dimensions before facts, reconciles and writes the success checkpoint. The ledger prevents duplicate and older batch replays even after Silver files are archived. A failed attempt rolls back all changes. A separate transaction logs the failure phase, exception class and available SQLSTATE. Correct the input or database issue and rerun the same batch. A connection outage can also prevent failure logging.

Within a batch the latest change_timestamp per key wins. Tied timestamps for the same key violate the staging primary key and roll back the batch. Across batches only strictly newer changes apply. INSERT upserts and can reactivate a deleted key. UPDATE and DELETE require an active match. Soft deletes preserve a tombstone. Superseded records, stale changes and unmatched updates or deletes count as rejected. Audit counts describe actual changes. A failed run counts all decoded rows as rejected. Missing or unreadable inputs may have unknown row counts recorded as zero.

## Reporting and reconciliation

Run in the target database after loading. The first query shows successful active counts at the end of each batch. The final query returns discrepancies only.

```sql
SELECT batch_id, target, received, inserted_count, updated_count, deleted_count,
       rejected, active_count, unaccounted
FROM gold.v_CDC
WHERE status='SUCCESS' AND target IN ('Fact_Production','Fact_Sales')
ORDER BY batch_id, target;

SELECT * FROM gold.v_ProductionKPI ORDER BY completion_date, plant_code, model_code;
SELECT * FROM gold.v_SalesKPI ORDER BY sales_month, currency, dealer_code, model_code;
SELECT * FROM gold.v_LeadTime ORDER BY vin;
SELECT * FROM gold.v_Reconciliation
WHERE row_difference<>0 OR net_difference<>0;
```

Production reports group by completion day, plant and model. Average hours exclude zero units. First-pass yield uses inspected, completed order/VIN rows. Coverage shows the inspected share. Recorded defects per 100 vehicles and rework hours per vehicle use total completed units. With partial coverage those rates can understate quality problems. The inspected-only columns use inspected units. No inspections means NULL quality rates, even with zero-filled Silver measures. The supplied DAY1 data lacks inspection records.

Sales reports group by invoice month, model, dealer, region and currency. Returns reduce signed units and net revenue. Average selling price uses positive sales only. Discount percentage uses total discount divided by gross. Amounts use decimal(19,4), hours decimal(16,4). No FX conversion is assumed. Zero denominators yield NULL. Aggregate underlying totals before recomputing ratios. Lead time uses one latest active sale per VIN with positive net units and the latest eligible completion on or before sale. A latest return suppresses that VIN. All KPI views exclude tombstones.

gold.Audit records per-run, per-target outcomes and UTC times. gold.v_CDC exposes the balance of received versus applied and rejected. gold.Reconciliation independently reconstructs the latest staged Silver state per business key and compares active counts by business date plus net sales by invoice date and currency. A mismatch rolls back the transaction including its reconciliation snapshot and blocks the success checkpoint. The failed audit and input archive are written separately. This boundary starts at Silver. Review raw-source and quarantine counts separately in the Silver manifest. Equal aggregate balances alone do not prove row-level equality.

## Operator review and controlled retry

Inspect rejection metadata before accessing any original files.

```sql
SELECT a.batch_id, a.run_id, a.target, a.status, a.rejected, r.reason,
       r.row_details, DATALENGTH(r.original_parquet) AS source_bytes, r.recorded_at
FROM gold.Rejection r
JOIN gold.Audit a ON a.run_id=r.run_id AND a.target=r.target
ORDER BY r.recorded_at DESC;
```

For accepted batches, row_details associates each skipped CDC change with its key, timestamp, operation and reason. The loader checks this list against the SQL audit counts. For a rollback, each Parquet file already read is preserved with the batch failure reason. An empty list on failure means there was no individual CDC decision available. Row numbers in contract errors start at one. Missing files and unread manifests have no Parquet bytes to archive. If writing the failure audit fails, the caller receives an error and the original Silver files must be retained.

The loader needs INSERT on gold.Rejection, SELECT on gold.Audit and gold.v_Reconciliation, and EXECUTE on gold.RejectedChanges in addition to the normal runtime grants. The approved correction workflow follows.

1. Identify the attempt by run_id and target. An authorized reviewer can retrieve original_parquet with a parameterized query on those keys and read the bytes using PyArrow. Preserve the original snapshot unchanged.
2. Have the source owner review the cause and approve a corrected Silver delivery. Compare it to the original. For a failed batch, run the same batch command manually after approval. It creates a separate attempt and repeats all validations.
3. For a successful batch, replay stays blocked. Send any approved correction as a newer change in a subsequent supported batch. Corrections after DAY3 require a separately approved extension. Never delete a checkpoint to force a replay.
4. Review the new audit, reconciliation and active counts. No automated retry or approval service is included.

## Hackathon privacy and retention policy

Keep evidence in the private hackathon SQL database for the duration of the event. Each snapshot includes the entire affected Parquet file, including accepted rows. Treat the bytes, business keys, detailed reasons, Silver inputs, quarantine paths, staging history and backups as private. Never put them in Git, public issues, demos, screenshots, logs or exported reports. Share aggregate counts only. Git exclusions cover common paths and formats but cannot prevent forced staging or detect secrets embedded in code. Check staged filenames and diffs before any commit.

Initialization creates empty database roles. The team lead must approve individual identities and record their purpose and access dates privately. A database administrator adds only an approved existing database user to gold_reviewer for read-only access using `ALTER ROLE gold_reviewer ADD MEMBER [approved_user]`. Revoke access immediately when no longer needed with `ALTER ROLE gold_reviewer DROP MEMBER [approved_user]`. Never assign a shared login. The gold.RejectionAccess row filter hides archive records from ordinary readers, including users with broad SELECT permission. Limit administrative and impersonation privileges to trusted administrators who can change the policy. Use a separate loader identity without reviewer membership. Give report consumers access only to the approved KPI views. Do not grant them database-wide or staging reads, audit details or procedure execution.

At hackathon close, stop ingestion and complete the final human review. The team lead approves manual removal of all evidence in the dedicated event database immediately after review, within 24 hours of the event ending. Any exception requires documented approval, a named owner and a new expiry date. No automated deletion runs. Temporarily assign the separate gold_custodian role only to the authorized cleanup operator. It permits whole-archive deletion without SELECT. Never combine this role with reviewer permissions. Confirm the database and scope before cleanup. A reviewer verifies zero remaining archive rows, then the administrator revokes both roles. Record only the cleanup date, operator and aggregate count privately.

Include the private staging history, source copies, quarantine and any temporary exports in the coordinated end-of-event cleanup with the respective owners. Retire the dedicated test database after final sign-off if appropriate. Restrict backup access until expiry and purge evidence again after any restore. Retain only approved aggregate results beyond the event. Do not remove live staging history while reconciliation is still required.

## Local evidence

On SQL Server 2025 Express with PyArrow 21.0.0 and pyodbc 5.3.0, all 15 tests passed (5 contract, 10 integration). The suite checks live SQL catalog definitions, reordered Parquet fields, byte-for-byte rejection retention, private reviewer access and revocation, cleanup permissions, rollback on reconciliation failure and recovery after correction. Gold sets rework hours, defect count and first-pass flag to zero for unavailable inspections, keeps inspection_available false and leaves the staging image intact. The following active counts came from SQL queries against synthetic Parquet fixtures matching the supplied change patterns.

| Batch | Active production | Active sales |
|---|---:|---:|
| DAY1 | 18 | 13 |
| DAY2 | 20 | 14 |
| DAY3 | 19 | 15 |

DAY3 sales audit returned 2 inserts, 1 update and 1 delete. The fixture produced 15 units and INR 1,484.5000 net revenue. All six fixture reconciliation groups balanced. The suite also checked initialization reruns, replay protection, stale changes, duplicate keys with different timestamps, late dealer backfill, partial and missing inspections, returns, zero denominators and rollback with retry after an injected SQL failure. These are synthetic results. Real Silver files and Azure SQL have not been tested.
