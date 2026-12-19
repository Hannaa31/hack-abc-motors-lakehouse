-- Run in Athena (workgroup hack-abc-motors-workgroup), database hack_abc_motors_gold.
-- name: gold_table_row_counts
SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM dim_date
UNION ALL SELECT 'dim_vehicle', COUNT(*) FROM dim_vehicle
UNION ALL SELECT 'dim_plant', COUNT(*) FROM dim_plant
UNION ALL SELECT 'dim_dealer', COUNT(*) FROM dim_dealer
UNION ALL SELECT 'dim_defect', COUNT(*) FROM dim_defect
UNION ALL SELECT 'fact_production', COUNT(*) FROM fact_production
UNION ALL SELECT 'fact_sales', COUNT(*) FROM fact_sales;
-- Expected after the 3 sample batches: dim_date 76 (75 + UNKNOWN), dim_vehicle 21, dim_plant 3, dim_dealer 4, dim_defect 3 (UNKNOWN, NONE, PAINT), fact_production 19, fact_sales 15.

-- name: orphan_fact_keys_must_be_zero
SELECT COUNT(*) AS orphan_rows FROM fact_sales f LEFT JOIN dim_vehicle v ON f.vehicle_key = v.vehicle_key WHERE v.vehicle_key IS NULL;

-- name: no_defect_member_present
SELECT * FROM dim_defect WHERE defect_key = 0;

-- name: iceberg_snapshots_fact_production
SELECT snapshot_id, committed_at, operation FROM "fact_production$snapshots" ORDER BY committed_at;
