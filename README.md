# HCL Cloud Data Engineering Hackathon — Automobile Manufacturing

This project implements a cloud-ready pipeline for automobile manufacturing. It processes DAY1 full-load and DAY2/DAY3 incremental CSV data into Bronze raw files, Silver Parquet outputs, and Gold dimensional warehouse data for production and sales KPIs.

## Objectives

- Preserve source data and lineage in a Bronze lake.
- Validate, transform, quarantine, and audit incremental data.
- Publish five conformed dimensions and production/sales change files.
- Load Azure SQL with reconciliation and replay protection.
- Develop and test locally before controlled cloud execution.

## Medallion architecture

```text
Source CSV files
      |
      v
Bronze: ADLS Gen2 / manufacturing / bronze/{DAY1|DAY2|DAY3}
      |
      v
Silver: Azure Functions (Python/Pandas) -> ADLS Gen2 Parquet
      |
      v
Gold: Azure SQL staging -> dimensional warehouse -> KPI views
```

The shared adapter supports local `data/lake/` storage and Azure Blob Storage/ADLS Gen2 through the private `manufacturing` container. Azure Functions hosts Silver execution; Azure SQL hosts Gold tables, procedures, audit, reconciliation, and KPI reporting. ADF, Synapse, Databricks, and Spark are not used.

## Team responsibilities

- **Harshith:** Bronze ingestion and shared storage (`src/bronze/`, `src/common/storage.py`).
- **Lavanya:** Silver transformation and Azure Functions (`src/silver/`, `function_app.py`).
- **Varun:** Gold data modelling and Azure SQL (`src/gold/`, `sql/`).
- **All three:** Cloud integration, contract validation, testing, and release review.

## Repository structure

```text
src/common/       Shared local/Azure storage interface
src/bronze/       Raw CSV ingestion and manifests
src/silver/       Validation, transformation, Parquet publication
src/gold/         SQL loading and Azure configuration helpers
sql/              Gold DDL, load procedures, KPI and reconciliation SQL
tests/            Bronze, Silver, and Gold automated tests
docs/             Module runbooks and operator review guidance
function_app.py   Azure Functions entry point
host.json         Functions host configuration
requirements*.txt Python dependencies by execution area
```

## Environment setup

Use an isolated Python 3.10+ environment; Python 3.12 is verified locally:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Local storage:

```powershell
$env:STORAGE_MODE = "local"
$env:LOCAL_STORAGE_ROOT = "data/lake"
```

For Azure, configure secrets only through a private shell, secure app settings, or Key Vault:

```text
STORAGE_MODE=azure
AZURE_STORAGE_CONTAINER=manufacturing
AZURE_STORAGE_CONNECTION_STRING=<private secret>
```

Gold SQL settings are described in `docs/gold.md`. This repository does not provision Azure resources.

## Batch execution

Extract the supplied archive outside the repository and run Bronze sequentially:

```powershell
python -m src.bronze.pipeline DAY1 "<extracted>\Car Manufacturing Use cases\Source Files Day 1"
python -m src.bronze.pipeline DAY2 "<extracted>\Car Manufacturing Use cases\Source Files Day 2"
python -m src.bronze.pipeline DAY3 "<extracted>\Car Manufacturing Use cases\Source Files Day 3"
```

Bronze expects 7 CSV files/137 rows for DAY1 and 2 CSV files/7 rows for each later batch. It ignores README/DOCX files, preserves CSV bytes and filenames, writes `manifest.json`, makes identical retries no-ops, and rejects changed retries. Silver runs `src.silver.pipeline.transform_batch(batch_id, storage)` after Bronze. Gold runs the SQL scripts and loader described in `docs/gold.md` against an approved existing database.

## Incremental loading and CDC

DAY1 is the initial load. DAY2 and DAY3 contain INSERT, UPDATE, and DELETE changes. Production uses `production_order_id + vin`; sales uses `invoice_id + invoice_line_no`. Silver maintains state and publishes changes; Gold applies ordered changes transactionally and prevents replay through batch/checkpoint controls.

## Data quality, quarantine, and audit

Bronze validates required files, readable CSV headers, hashes, sizes, row counts, and batch status. Invalid Bronze files are preserved under `quarantine/{batch_id}/` with a rejection reason. Silver preserves rejected records, raw CSV representations, source locations, and reasons. Manifests record input, accepted, rejected, duplicate, operation, and output metrics. Gold records audit, rejection, staging, checkpoint, and reconciliation results. Operators review warnings and quarantine before controlled correction and reprocessing.

## Automated tests and human-in-the-loop

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

Tests cover Bronze copying/validation/quarantine/idempotency, Silver contracts and Parquet publication, and Gold contracts, configuration safety, reconciliation, rollback, and replay controls where the required database is available. Human approval is required before staging/merging, cloud ingestion, Azure deployment, SQL initialization, or reprocessing rejected data.

## Verified cloud execution results

The approved Silver cloud execution processed DAY1, DAY2, and DAY3 sequentially. Gold reconciliation consumed the resulting publications with these final active counts:

| Batch | Production | Sales |
|---|---:|---:|
| DAY1 | 18 | 13 |
| DAY2 | 20 | 14 |
| DAY3 | 19 | 15 |

Final net revenue was **INR 22,059,000**. The run produced **72 reconciliation groups**, **0 reconciliation discrepancies**, and **0 duplicate facts**. These are reported cloud-execution results; this integration step does not rerun ingestion or deployment.

## Known limitations

- Live Azure Storage, Functions hosting, and Azure SQL require separately configured credentials, network access, and existing resources.
- Gold SQL integration tests require the documented ODBC driver and an authorized disposable database.
- The supplied archive must remain outside Git.
- Local fixtures do not replace review of real manifests, quarantine records, and reconciliation results.

See `docs/bronze.md`, `docs/silver.md`, and `docs/gold.md` for detailed procedures, security guidance, and release controls.
