# Architecture

## Flow

```mermaid
flowchart LR
  subgraph SRC[Source files per batch]
    A1[Reference CSV<br/>vehicle, model, plant, dealer, calendar]
    A2[Production snapshot + CDC CSV]
    A3[Sales snapshot + CDC CSV]
    A4[Quality inspection JSON<br/>optional - not in sample]
  end
  SRC -->|landing/batch_id/| B[(BRONZE<br/>raw all-string Parquet<br/>+ batch/file metadata<br/>+ manifest)]
  B --> S[(SILVER<br/>typed, validated,<br/>deduplicated current-state<br/>+ event logs)]
  B -. rejected rows .-> Q[(QUARANTINE<br/>raw record + reasons<br/>+ file/row/batch)]
  S -. rejected rows .-> Q
  S --> G[(GOLD<br/>5 dimensions + 2 facts)]
  G --> K[KPI SQL<br/>Athena]
  B & S & G --> R{Reconciliation}
  R --> AU[(AUDIT<br/>run + reconciliation reports)]
```

## Layers

| Layer | Purpose | Local storage | AWS storage |
|---|---|---|---|
| Landing | where a batch folder `batch_YYYYMMDD_NNN/` is dropped | `sample_data/batches/` | `s3://<bucket>/hack/automotive/landing/` |
| Bronze | untouched raw data (all strings) + `_batch_id`, `_source_file`, `_source_file_sha256`, `_row_number`, `_ingested_at_utc`, `_record_origin`, `_corrupt_record` | `bronze/<source>/ingest_batch_id=<id>/file_sha=<sha>/` Parquet | same layout in S3 (Athena external tables) |
| Silver | typed + validated + de-duplicated; current-state tables and immutable event logs | `silver/<table>/` Parquet | Iceberg tables in `hack_abc_motors_silver` |
| Quarantine | invalid / duplicate / conflicting rows with reasons | `quarantine/<source>/batch_id=<id>/` | same in S3 |
| Gold | dimensional warehouse (exactly 5 dimensions + 2 facts) | `gold/<table>/` Parquet | Iceberg tables in `hack_abc_motors_gold` |
| Audit | per-batch/per-layer audit JSON + reconciliation reports + KPI results | `audit/` | `s3://.../audit/` |

## Key design decisions (plain language)

1. **Same transformation code locally and on AWS.** Everything between "read" and "write" is plain PySpark. Only `table_store.py` differs: `ParquetStore` (laptop, no AWS needed) vs `IcebergStore` (Glue, uses `MERGE INTO`). Both classify rows as *inserted / updated / unchanged* with the same `_row_hash` rule, so a re-run changes nothing.
2. **Silver keeps history, not just the latest row.** Every legitimate change event is stored in `production_event_log` / `sales_event_log`; `production_order` / `sales_invoice_line` hold the current state. Deletes are tombstones (`is_deleted = true`), so a late, older event can never resurrect a deleted record.
3. **Version ordering = `change_timestamp`, then batch id.** A snapshot row has no change timestamp, so it is the oldest possible version. We never invent an ordering: two different rows with the same key *and* the same version are both quarantined as `CONFLICT`.
4. **Gold physically deletes cancelled/deleted facts** (the supplied README expects this); the delete is still auditable through the Silver tombstone, the event log and the audit counts.
5. **Stable surrogate keys.** The dimension table *is* the persisted business-key -> surrogate-key map. Existing members never change key; new members get `max(key)+row_number` ordered by business key. Reserved keys: `-1` UNKNOWN member in every dimension, `0` = "No Defect" in `dim_defect`.
6. **Late-arriving references.** A valid fact whose VIN/plant/dealer is not in the reference data yet is *kept* with key `-1`. When the reference arrives, the next run re-resolves every fact still on `-1` (controlled back-fill, an update in place - no duplicates).
7. **Missing is not zero.** Orders with no inspection data keep `NULL` defect_count / rework_hours / first_pass_flag and `defect_key = -1`. A genuinely inspected zero-defect order has `0`, `first_pass_flag = 1`, `defect_key = 0`. KPIs 3-5 therefore use inspected rows only (numerator and denominator).
8. **Reconciliation gates success.** After Gold, `reconcile.py` replays the raw Bronze rows independently and compares source -> Silver -> Gold counts, sums by date and currency, grain, referential integrity and (optionally) the supplied README expectations. Any failed mandatory check marks the run `FAILED_RECONCILIATION` and the job exits non-zero.

## Gold model

```mermaid
erDiagram
  dim_date ||--o{ fact_production : date_key
  dim_vehicle ||--o{ fact_production : vehicle_key
  dim_plant ||--o{ fact_production : plant_key
  dim_defect ||--o{ fact_production : defect_key
  dim_date ||--o{ fact_sales : date_key
  dim_vehicle ||--o{ fact_sales : vehicle_key
  dim_dealer ||--o{ fact_sales : dealer_key
  fact_production { int date_key int vehicle_key int plant_key int defect_key string production_order_id string vin int units_produced decimal actual_hours decimal rework_hours int defect_count int first_pass_flag }
  fact_sales { int date_key int vehicle_key int dealer_key string invoice_id int line_no string vin int units_sold decimal gross_amount decimal discount_amount decimal net_sales_amount string currency }
```

Additions to the required attribute lists, each justified: `fact_production.defect_key` (the case study says `dim_defect` classifies the primary defect of an order - without the key the dimension would be orphaned), `vin` on both facts (degenerate merge key; keeps the grain testable when `vehicle_key = -1`), `currency` on `fact_sales` (reconciliation by currency), `dim_date.day_name` and `dim_vehicle.engine_type` (present in the source), and the audit columns `etl_batch_id`, `etl_loaded_at_utc`, `record_origin`, `_row_hash`.

## AWS deployment architecture

```mermaid
flowchart LR
  L[S3 landing/batch_id] --> W
  subgraph W[Glue workflow hack-abc-motors-workflow]
    J1[hack-abc-motors-landing-to-bronze] --> J2[hack-abc-motors-bronze-to-silver] --> J3[hack-abc-motors-silver-to-gold<br/>+ reconciliation gate]
  end
  J1 --> BR[S3 bronze]
  J2 --> SI[(Iceberg silver<br/>Glue Catalog)]
  J3 --> GO[(Iceberg gold<br/>Glue Catalog)]
  GO --> ATH[Athena workgroup<br/>hack-abc-motors-workgroup]
  W --> CW[CloudWatch log group<br/>hack-abc-motors-glue-logs]
```

The brief names two Glue jobs (bronze-to-silver, silver-to-gold). We added a third, `landing-to-bronze`, so that Bronze (Member A) can be run and re-run on its own; the Silver job reads whatever Bronze landed for the batch. The Gold job also runs reconciliation as its last step.

## Bronze publication model (final hardening)
Each file is written to a unique `bronze/<source>/ingest_batch_id=<id>/file_sha=<sha12>/pub=<token>/` folder, verified, and only then committed by writing `bronze/_manifest/index/batch_id=<id>/<source>__<sha>__<origin>.json`. `read_bronze` and reconciliation read exactly the committed folders listed by that index, so partial writes are invisible and an existing valid version survives a failed re-ingest, without needing an atomic rename (which S3 does not have). Stage failure semantics: data problems -> `CORRUPT` (pipeline continues, completeness contract decides); infrastructure problems -> `FAILED` and an exception that stops the run before Silver.

Gold full refresh replaces facts through `TableStore.overwrite` (local: write-verify-swap with crash recovery; Iceberg: snapshot overwrite). Key integrity is enforced in `TableStore.upsert` (non-null keys, deterministic exact-duplicate collapse, conflicts rejected, unique existing target).
