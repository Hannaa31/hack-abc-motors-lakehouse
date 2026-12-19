-- ABC Motors | Quality KPIs (Athena engine 3)
-- IMPORTANT: Gold stores NULL (not 0) for defect_count / rework_hours / first_pass_flag when an order was
-- never inspected (e.g. all Day-1 orders).  Missing is NOT treated as zero, so every quality KPI below is
-- computed over INSPECTED rows only, in numerator AND denominator.  inspection_coverage shows how many
-- completed orders that is.

-- name: quality_inspection_coverage
SELECT COUNT(*) AS completed_orders,
       COUNT(defect_count) AS inspected_orders,
       100.0 * COUNT(defect_count) / NULLIF(COUNT(*), 0) AS inspection_coverage_pct
FROM fact_production;

-- name: kpi3_first_pass_yield_overall
-- KPI 3 First-Pass Yield (%) = 100 * SUM(first_pass_flag) / COUNT(completed inspected VINs)
-- Grain: one completed, inspected production order per VIN (first_pass_flag IS NOT NULL).
SELECT 100.0 * SUM(first_pass_flag) / NULLIF(COUNT(first_pass_flag), 0) AS first_pass_yield_pct,
       COUNT(first_pass_flag) AS inspected_completed_vins
FROM fact_production
WHERE first_pass_flag IS NOT NULL;

-- name: kpi3_first_pass_yield_by_plant
SELECT p.plant_name,
       100.0 * SUM(f.first_pass_flag) / NULLIF(COUNT(f.first_pass_flag), 0) AS first_pass_yield_pct,
       COUNT(f.first_pass_flag) AS inspected_completed_vins
FROM fact_production f
JOIN dim_plant p ON f.plant_key = p.plant_key
WHERE f.first_pass_flag IS NOT NULL
GROUP BY p.plant_name
ORDER BY p.plant_name;

-- name: kpi4_defects_per_100_vehicles_overall
-- KPI 4 Defects per 100 Vehicles = 100 * SUM(defect_count) / SUM(units_produced). Filter: inspected rows, units_produced > 0.
SELECT 100.0 * SUM(defect_count) / NULLIF(SUM(units_produced), 0) AS defects_per_100_vehicles,
       SUM(units_produced) AS inspected_units
FROM fact_production
WHERE defect_count IS NOT NULL AND units_produced > 0;

-- name: kpi4_defects_per_100_vehicles_by_defect
SELECT d.defect_code, d.defect_category,
       100.0 * SUM(f.defect_count) / NULLIF(SUM(f.units_produced), 0) AS defects_per_100_vehicles,
       SUM(f.units_produced) AS inspected_units
FROM fact_production f
JOIN dim_defect d ON f.defect_key = d.defect_key
WHERE f.defect_count IS NOT NULL AND f.units_produced > 0
GROUP BY d.defect_code, d.defect_category
ORDER BY d.defect_code;

-- name: kpi5_rework_hours_per_vehicle_overall
-- KPI 5 Rework Hours per Vehicle = SUM(rework_hours) / SUM(units_produced). Filter: inspected rows, units_produced > 0.
SELECT CAST(SUM(rework_hours) AS DOUBLE) / NULLIF(SUM(units_produced), 0) AS rework_hours_per_vehicle,
       SUM(units_produced) AS inspected_units
FROM fact_production
WHERE rework_hours IS NOT NULL AND units_produced > 0;

-- name: kpi5_rework_hours_per_vehicle_by_plant
SELECT p.plant_name,
       CAST(SUM(f.rework_hours) AS DOUBLE) / NULLIF(SUM(f.units_produced), 0) AS rework_hours_per_vehicle
FROM fact_production f
JOIN dim_plant p ON f.plant_key = p.plant_key
WHERE f.rework_hours IS NOT NULL AND f.units_produced > 0
GROUP BY p.plant_name
ORDER BY p.plant_name;
