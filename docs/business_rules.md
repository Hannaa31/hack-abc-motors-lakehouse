# Business rules (as implemented)

Rule codes below are exactly the `reject_reasons` written to quarantine.

## Identity / VIN
* VIN: whitespace removed, upper-cased, must be exactly 17 characters `[A-Z0-9]` -> `MISSING_VIN`, `INVALID_VIN_FORMAT`. (ISO 3779 also forbids I, O, Q; the brief only asks for 17 characters, so that extra rule is **not** enforced.)
* Codes (plant, dealer, model, defect, ids) are trimmed and upper-cased; variant / fuel type are title-cased.

## Production
| Rule | Code |
|---|---|
| Order id and plant mandatory | `MISSING_PRODUCTION_ORDER_ID`, `MISSING_PLANT_CODE` |
| Order + VIN is the unique key | within a batch: exact duplicate -> `DUPLICATE`; same version, different content -> `CONFLICT` |
| Timestamps parse; completion >= start | `INVALID_<COL>`, `COMPLETION_BEFORE_START`, `PLANNED_COMPLETION_BEFORE_START` |
| Status in Completed / In Progress / Planned / Cancelled | `INVALID_STATUS` |
| Completed order needs completion date, units >= 1, actual hours > 0 | `COMPLETED_WITHOUT_COMPLETION_DATE`, `COMPLETED_UNITS_NOT_POSITIVE`, `COMPLETED_WITHOUT_ACTUAL_HOURS`, `COMPLETED_ACTUAL_HOURS_NOT_POSITIVE` |
| In-progress order has no produced units | `UNITS_ON_INCOMPLETE_ORDER` |
| No negative numbers | `NEGATIVE_UNITS_PRODUCED`, `NEGATIVE_ACTUAL_HOURS`, `NEGATIVE_STANDARD_HOURS`, `NEGATIVE_REWORK_HOURS`, `NEGATIVE_DEFECT_COUNT` |
| CDC rows carry operation + change timestamp; INSERT/UPDATE carry all quality measures | `INVALID_OPERATION`, `MISSING_CHANGE_TIMESTAMP`, `INCOMPLETE_QUALITY_MEASURES` |
| DELETE rows are audit images - only identity + version are mandatory | - |

## Quality
* `first_pass_flag` is 0/1 (`INVALID_FIRST_PASS_FLAG`); first pass = 1 requires rework = 0 (`FIRST_PASS_WITH_REWORK`).
* `primary_defect_code = NONE` iff `defect_count = 0` (`DEFECT_CODE_INCONSISTENT`).
* Inspection detail (when a JSON source exists): defect_count >= 0, rework >= 0, outcome PASS/FAIL/REWORK. Aggregation to order/VIN grain: sum of defects and rework; first-pass = initial (earliest) inspection PASS and zero rework, NULL when several inspections lack timestamps; primary defect = code with most defects (tie: alphabetical), `NONE` when zero defects, NULL when defects exist but no code was supplied.

## Sales
* `net = gross - discount` (tolerance 0.005) -> `NET_AMOUNT_MISMATCH`; money is `DECIMAL(18,2)`; missing amounts are rejected, never defaulted to 0.
* Quantity > 0 = sale, < 0 = return (kept; sign checks `NEGATIVE_GROSS_ON_SALE`, `POSITIVE_GROSS_ON_RETURN`, `DISCOUNT_SIGN_MISMATCH`, `DISCOUNT_EXCEEDS_GROSS`); 0 -> `ZERO_UNITS_SOLD`.
* A `DELETE` change = cancelled invoice: not a posted sale, removed from Gold.
* Currency must be the reporting currency (INR). No FX table was supplied, so any other currency is quarantined as `UNSUPPORTED_CURRENCY_NO_FX_RATE` instead of being converted with an invented rate.

## Referential integrity (not a rejection reason)
Orphan VIN / plant / dealer / model references are **reported** (audit `silver__referential_integrity`) and mapped to the `-1` UNKNOWN dimension member in Gold, then back-filled when the reference arrives.

## Gold inclusion
`fact_production`: completed, not deleted, with a completion date. `fact_sales`: all non-deleted lines (sales and returns).

## KPI definitions
See `sql/kpi/*.sql`; every query documents grain, filter and denominator and divides with `NULLIF`.
* KPI 3-5 use inspected rows only (see architecture decision 7). KPI 3's denominator is the number of inspected completed production orders (one per VIN in the sample).
* KPI 6, 7, 9 include returns (negative values) so they are net figures; KPI 8 uses `units_sold > 0` only.
* KPI 10 uses one row per sold VIN: first positive sale vs latest completed production, so returned or re-sold VINs are counted once.

## Final hardening additions
* **Batch completeness.** Baseline (Day-1 style) batches must contain vehicle_master, model_catalog, plant_master, dealer_master, calendar, production_snapshot and sales_snapshot; incremental batches must contain production_cdc and sales_cdc; quality_inspection and defect_master are optional and reported as absent. A required file that is missing, empty or CORRUPT stops the batch before Silver. The lists live in `contracts.BATCH_CONTRACT` and can be overridden through `cfg.extra`.
* **Duplicate files.** Re-delivery of the same file in the same batch is skipped; the same bytes in another batch are ingested for that batch. File-level and row-level duplication are separate metrics (Bronze `records_duplicated` counts rows of skipped identical files; Silver counts duplicate records).
* **Provenance of combined rows** is SUPPLIED, SYNTHETIC, MIXED (both) or UNKNOWN (no source) - never `MAX()`.
* **Uninspected production orders** (`defect_count IS NULL`) legitimately carry `defect_key = -1`; this is not an integrity failure and is counted separately from an observed defect code that did not resolve.
* **Full refresh** replaces fact tables with the freshly derived content (tombstoned and non-completed rows excluded); dimensions keep their surrogate keys and never lose members.
* **KPI assumptions** (KPI 3 grain, KPI 10 first positive sale vs latest completed production) and the **Day-3 sales count of 15** are documented evaluator questions - see `final_hardening_review.md`. Supplier/inventory data was not supplied and is not fabricated.
