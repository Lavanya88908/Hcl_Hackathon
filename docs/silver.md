# Automobile manufacturing Silver

Run from the repository root. The entry point is `src.silver.pipeline.transform_batch(batch_id, storage)`. It returns the successful manifest. All storage paths are relative to the configured root or container. The pipeline uses `read_bytes`, `exists` and `write_bytes`. It performs no ingestion or warehouse writes.

## Local verification with the supplied ZIP

PowerShell, with Python 3.12 or newer installed

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
$env:SILVER_TEST_ZIP = "$HOME\Downloads\Car Manufacturing Use cases.zip"
.\.venv\Scripts\python -m unittest discover -s tests -v
```

The test adapter reads CSV members directly into memory, provides a minimal Bronze manifest and verifies the Parquet bytes. It never extracts the ZIP. Without the variable, private-data tests are skipped. Keep datasets, outputs, settings and secrets out of Git.

| Batch | Active orders | Completed | Active sales | Production I/U/D | Sales I/U/D |
|---|---:|---:|---:|---|---|
| DAY1 | 20 | 18 | 13 | 18/0/0 | 13/0/0 |
| DAY2 | 20 | 20 | 14 | 2/1/0 | 2/1/1 |
| DAY3 | 19 | 19 | 15 | 0/2/1 | 2/1/1 |

DAY3 has 14 prior sales plus two inserts minus one deletion. Updates leave counts unchanged.

## Running against shared storage

After Harshith's `src/common/storage.py` and the Bronze batches are available, run the following locally. Ensure `data/lake/` is excluded from Git before writing any files. For a private local exclusion, add `/data/lake/` to `.git/info/exclude`.

```powershell
$env:STORAGE_MODE = "local"
$env:LOCAL_STORAGE_ROOT = "data/lake/"
.\.venv\Scripts\python -c "from src.common.storage import storage_from_env; from src.silver.pipeline import transform_batch; s=storage_from_env(); [print(transform_batch(b,s)['active']) for b in ('DAY1','DAY2','DAY3')]"
```

Use the mode spelling supported by the shared adapter. Each `bronze/{batch_id}/` needs a JSON object in `manifest.json` and the original CSV names. DAY1 reads calendar, dealer_master, dealer_sales, model_catalog, plant_master, production_orders_cdc and vehicle_master. Later batches read `fact_production_dayN_incremental.csv` and `fact_sales_dayN_incremental.csv` for N equal to 2 or 3.

## Transformation rules

- Normalize headers to lowercase with underscores, trim and collapse text whitespace and uppercase identifiers, currency and operations. Accept 17 alphanumeric VIN characters for the synthetic fleet. Parse ISO dates and timestamps. Offset-aware timestamps convert to UTC and naive timestamps are treated as UTC. DAY1 has no CDC clock, so completion time, actual start for unfinished orders and invoice midnight provide deterministic initial timestamps.
- DAY1 writes `silver/DAY1/dim_{date,vehicle,plant,dealer,defect}.parquet`. The source calendar date_key is retained. No SQL keys are generated. Pandas joins vehicles to the validated model catalog by model_code. Defect codes UNKNOWN, NONE and PAINT have null descriptive attributes.
- DAY1 rejects unresolved references. Later batches retain valid changes and report missing dimension fields, values and business keys in `late_references` for reconciliation. Missing inspection evidence yields UNKNOWN and zeros for availability, rework, defects and first pass. Explicit measurements including zero are evidence unless availability explicitly says otherwise. Filter on inspection_available for yield.
- Sales map quantity and gross_sales_amount to units_sold and gross_amount. Positive units and nonnegative decimal(18,2) amounts are required. Gross minus discount must equal net exactly. Currency stays in source units. Cancellations use DELETE.
- Each `silver/{batch_id}/` contains `production_changes.parquet`, `sales_changes.parquet`, `state/production.parquet` and `state/sales.parquet`. Explicit Arrow schemas keep empty change files readable. The state includes last-change metadata. Production also retains status and available planning fields. A date-only completion never fabricates a time. In-progress orders stay in state until completed. Their completion INSERT goes to Gold unchanged.
- Production keys are (production_order_id, vin) and sales keys are (invoice_id, invoice_line_no). DAY1 keeps the first valid row. CDC expects one logical change per key per batch with full after-images or prior values on DELETE. Latest valid timestamp wins among competing versions against incoming state, with first source row breaking ties. This does not support ordered chains of different transitions on one key within one batch. Reject stale timestamps, conflicting INSERTs and UPDATE/DELETE without an active completed key. Prior DELETE clocks protect removed keys. DELETE remains in the change file and disappears from active state.
- `quarantine/{batch_id}/rejections.jsonl` records rejected rows, source line and reason when present. Duplicates are included in rejected counts. Input equals accepted plus rejected. The Silver manifest records CSV SHA-256 hashes, per-file counts, totals, operation counts, active counts, warnings and output paths. SUCCESS means publication completed, including any quarantine. Inspect counts before loading Gold.
- Read only outputs listed in a successful manifest. It is written last. A failed initial write can be retried. Identical published inputs return the existing manifest without writes. Changed published CSVs or missing published outputs require controlled recovery. Rebuild corrected history in a clean isolated root in batch order. Use a single writer and serialize requests across instances. The in-process lock cannot provide a distributed lease through this interface. Processing is in memory for hackathon-sized batches.

## Operator review and controlled correction

1. Check the Silver manifest counts and late references before releasing a batch to Gold. SUCCESS means publication finished. It does not approve the data. Hold downstream processing for human review if there are rejects, warnings or reconciliation discrepancies.
2. Open the listed `quarantine/{batch_id}/rejections.jsonl` in a restricted environment. Each JSON object has the source filename, one-based physical line and end_line, reason, parsed record and raw_csv. Decode the JSON to recover original CSV quoting, whitespace and line endings. For a wrong field count, record is a list. For a duplicate, compare both versions against the Bronze file identified by the manifest SHA-256.
3. Keep original Bronze, quarantine and published outputs unchanged. Record the proposed correction, evidence and reviewer decision outside the public repository. A file-level CSV parse error can prevent publication entirely. Inspect the original Bronze file in that case.
4. After human approval, validate corrected input in a separate storage root. Rebuild in order through all affected batches, run the tests, compare keys, counts, amounts and remaining exceptions, and obtain sign-off before promotion. The pipeline blocks changed source hashes for published batches. Never remove a success manifest to bypass this check.

## HTTP and future Azure deployment

1. Integrate the shared adapter. Use an existing Linux Python Function App with Functions runtime 4, a supported Python version such as 3.12, working host storage (`AzureWebJobsStorage`) and `FUNCTIONS_WORKER_RUNTIME=python` where applicable. Configure `STORAGE_MODE=azure`, `AZURE_STORAGE_CONTAINER=manufacturing` and `AZURE_STORAGE_CONNECTION_STRING` through secure app settings or a Key Vault reference. Confirm mode names with the adapter owner. The storage identity or connection needs Bronze read and Silver/quarantine read and write access.
2. For a local HTTP check with Core Tools v4, activate the virtual environment, configure local mode as above and run `func start` with host storage configured. POST JSON such as `{"batch_id":"DAY1"}` to `http://localhost:7071/api/transform`. The query parameter batch_id also works. Invalid batch IDs return 400, missing inputs or history conflicts return 409, unexpected failures return 500 and success returns the manifest.
3. For a future authorized release, sign in with Azure CLI and prepare a clean staging directory containing only host.json, function_app.py, requirements.txt, src/silver Python sources and the shared src/common runtime sources. Include any dependencies required by the shared adapter. Exclude the virtual environment, local settings, caches, credentials, data and tests. From that staging directory run `func azure functionapp publish <existing-app-name> --build remote`. Remote build installs Linux dependencies from requirements.txt. See the [Microsoft Python Functions guide](https://learn.microsoft.com/en-us/azure/azure-functions/functions-reference-python).
4. Use HTTPS and the function key in the x-functions-key header. Supply the URL and key from secure environment variables. Run batches sequentially and check each manifest before advancing.

```powershell
Invoke-RestMethod -Method Post -Uri "$env:FUNCTION_BASE_URL/api/transform" -Headers @{"x-functions-key"=$env:FUNCTION_KEY} -ContentType "application/json" -Body '{"batch_id":"DAY1"}'
```
