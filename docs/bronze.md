# Bronze ingestion

Bronze copies only CSV files into `bronze/{batch_id}/` without changing bytes or filenames. It validates required files, UTF-8 CSV headers, records SHA-256 hashes, sizes, row counts, timestamps, and writes `manifest.json` last. A successful identical retry is a no-op; a retry with different hashes fails.

## Local execution

```powershell
$env:STORAGE_MODE = "local"
$env:LOCAL_STORAGE_ROOT = "data/lake"
python -m src.bronze.pipeline DAY1 "<source>\Source Files Day 1"
python -m src.bronze.pipeline DAY2 "<source>\Source Files Day 2"
python -m src.bronze.pipeline DAY3 "<source>\Source Files Day 3"
pytest -q
```

## Azure configuration

Install `requirements-bronze.txt`, set `STORAGE_MODE=azure`, `AZURE_STORAGE_CONNECTION_STRING` to the storage account connection string, and `AZURE_STORAGE_CONTAINER=manufacturing`. The adapter uses Azure Blob Storage block blobs and works with ADLS Gen2 accounts through the Blob endpoint. Deploying or provisioning resources is intentionally outside this module.
