# Data dictionary

## Source -> canonical mapping (frozen in `contracts/source_registry.json`)
| Source file pattern | Source name | Notable mapping |
|---|---|---|
| `vehicle_master*.csv` | vehicle_master | identity |
| `model_catalog*.csv`, `dealer_master*.csv`, `calendar*.csv` | same | identity |
| `plant_master*.csv` | plant_master | `daily_capacity_units` -> `capacity` |
| `production_orders*.csv` | production_snapshot | Day-1 snapshot (file is named "cdc" but has no operation column) |
| `fact_production*.csv` | production_cdc | `batch_id` -> `source_batch_label`; status derived = Completed |
| `dealer_sales*.csv` | sales_snapshot | `invoice_line_no` -> `line_no`, `quantity` -> `units_sold`, `gross_sales_amount` -> `gross_amount` |
| `fact_sales*.csv` | sales_cdc | `invoice_line_no` -> `line_no` |
| `quality_inspection*.json` | quality_inspection | optional, not in the sample files |
| `defect_master*.csv` | defect_master | optional, not in the sample files |

## Bronze metadata columns (every source)
`_batch_id`, `_source_name`, `_source_file`, `_source_file_sha256`, `_row_number`, `_ingested_at_utc` (UTC), `_record_origin` (`SUPPLIED` | `SYNTHETIC`), `_corrupt_record` (non-null = malformed row).

## Silver tables
`vehicle`, `model_catalog`, `plant_master`, `dealer_master`, `calendar`, `defect_master` (optional) - typed reference current state.
`production_order` (key production_order_id + vin), `sales_invoice_line` (key invoice_id + line_no) - current state with `is_deleted`, `_version`, `_operation`, `_change_timestamp`, `_batch_id`.
`production_event_log`, `sales_event_log` - every valid change event ever received.
`quality_inspection`, `quality_by_order` - only when an inspection source exists.
All carry `_row_hash` (hash of business columns, drives idempotent upserts).

## Gold tables (see `contracts/gold_model.json`)
| Table | Grain / key | Columns |
|---|---|---|
| dim_date | date_key (yyyymmdd) | full_date, day, month, quarter, year, week, day_name |
| dim_vehicle | vin | vehicle_key, model_code, model_name, variant, engine_type, fuel_type, model_year |
| dim_plant | plant_code | plant_key, plant_name, city, state, country, capacity (daily units) |
| dim_dealer | dealer_code | dealer_key, dealer_name, region, city, state |
| dim_defect | defect_code | defect_key, defect_category, severity, defect_description |
| fact_production | production_order_id + vin | date_key (completion), vehicle_key, plant_key, defect_key, units_produced, actual_hours, rework_hours, defect_count, first_pass_flag |
| fact_sales | invoice_id + line_no | date_key (invoice), vehicle_key, dealer_key, vin, units_sold, gross_amount, discount_amount, net_sales_amount, currency |

Every Gold table also has `etl_batch_id`, `etl_loaded_at_utc`, `record_origin`, `_row_hash`.
Special members: `-1` UNKNOWN in all five dimensions, `0` = "No Defect" (code NONE) in dim_defect.

## Quarantine columns
`batch_id, source_name, source_file, row_number, record_origin, reject_type (INVALID|DUPLICATE|CONFLICT), reject_reasons (; separated), natural_key, raw_record (original row as JSON), quarantined_at_utc`.

## Audit record (`audit/pipeline_audit/batch_id=<id>/<layer>__<source>.json`)
`batch_id, layer, source_name, records_read, records_valid, records_rejected, records_inserted, records_updated, records_deleted, records_duplicated, records_unchanged, records_stale, processing_status, started_at_utc, completed_at_utc, message, extra`.

## Schema notes (final hardening)
* Bronze `_row_number` and Silver quarantine `row_number` are 64-bit (`bigint`): a per-file **ingestion ordinal** (1-based, file order).
* Silver quarantine tables include `corrupt_record` (string): the original malformed CSV line (NULL for well-formed rows). Layout: `contracts/quarantine_schema.json`.
* Gold `record_origin` can now be `SUPPLIED`, `SYNTHETIC`, `MIXED` or `UNKNOWN` (combined provenance).
* Bronze audit `extra` carries `error_class` (`DATA_QUALITY` | `INFRASTRUCTURE`) and per-file `rows_skipped_duplicate`; Gold fact audits carry per-FK `unknown_*_key_rows` instead of `unknown_key_rows_in_batch`.
