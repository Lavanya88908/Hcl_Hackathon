# Silver cloud execution | 19 December 2026

The deployed Python 3.14 Azure Function processed DAY1, DAY2 and DAY3 sequentially through the function-key protected `POST /api/transform` endpoint. All three Bronze manifests reported success. The SHA-256 hashes of all 11 source CSVs matched Bronze and Silver. Each HTTP response matched its persisted Silver manifest.

## Cloud audit

| Batch | Request start (UTC) | HTTP | Duration (ms) | Input | Accepted | Rejected | Duplicates | Silver status |
|---|---|---:|---:|---:|---:|---:|---:|---|
| DAY1 | 10:05:04 | 200 | 989.78 | 137 | 137 | 0 | 0 | SUCCESS |
| DAY2 | 10:06:06 | 200 | 2702.12 | 7 | 7 | 0 | 0 | SUCCESS |
| DAY3 | 10:06:12 | 200 | 601.29 | 7 | 7 | 0 | 0 | SUCCESS |

All 151 input rows were accepted, including DAY1 reference data. No late references or quarantine files were found. Application Insights recorded three successful executions and zero exceptions during the verification window.

## ADLS outputs and Gold handoff

Verified 17 Parquet files and three manifests in the manufacturing container. Each batch has a `silver/{batch_id}/manifest.json` and the four Parquet files below. Counts are rows read back from storage.

| Output relative to batch directory | DAY1 | DAY2 | DAY3 |
|---|---:|---:|---:|
| production_changes.parquet | 18 | 3 | 3 |
| sales_changes.parquet | 13 | 4 | 4 |
| state/production.parquet | 20 | 20 | 19 |
| state/sales.parquet | 13 | 14 | 15 |

DAY1 also contains `dim_date.parquet` (75), `dim_vehicle.parquet` (20), `dim_plant.parquet` (2), `dim_dealer.parquet` (3) and `dim_defect.parquet` (3).

Gold consumes the DAY1 dimensions and both change files in batch order. Counts below use insert / update / delete order. The snapshots are for reconciliation.

| Batch | Production I/U/D | Sales I/U/D | Active completed orders | Active sales |
|---|---|---|---:|---:|
| DAY1 | 18/0/0 | 13/0/0 | 18 | 13 |
| DAY2 | 2/1/0 | 2/1/1 | 20 | 14 |
| DAY3 | 0/2/1 | 2/1/1 | 19 | 15 |

All 20 DAY1 orders and 18 production events had zero defect count, rework hours, first-pass flag and inspection availability, with UNKNOWN classification. Exclude unavailable inspections from yield calculations. The two unfinished orders became completed DAY2 inserts.

## Operational follow-up

At the last cloud check the host reported Running, while the Flex deployment record still showed RuntimeStarting after Core Tools received Forbidden during its administrative health check. Review that discrepancy separately. All three batches completed successfully. Preserve their manifests and outputs.
