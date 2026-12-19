-- ABC Motors | Manufacturing KPIs (Amazon Athena engine 3 / Trino SQL)
-- Database: hack_abc_motors_gold   (tables are referenced unqualified; run with the workgroup's database set)
-- Grain of fact_production: one row per production_order_id + vin (completed orders only).
-- Safe division: every ratio uses NULLIF(denominator, 0).

-- name: kpi1_production_volume_overall
-- KPI 1 Production Volume = SUM(units_produced). Grain: fact_production row. Filter: none (all completed orders in Gold).
SELECT SUM(units_produced) AS production_volume
FROM fact_production;

-- name: kpi1_production_volume_by_plant_model_day
SELECT d.full_date, p.plant_code, p.plant_name, v.model_code, v.model_name,
       SUM(f.units_produced) AS production_volume
FROM fact_production f
JOIN dim_date d    ON f.date_key = d.date_key
JOIN dim_plant p   ON f.plant_key = p.plant_key
JOIN dim_vehicle v ON f.vehicle_key = v.vehicle_key
GROUP BY d.full_date, p.plant_code, p.plant_name, v.model_code, v.model_name
ORDER BY d.full_date, p.plant_code, v.model_code;

-- name: kpi2_avg_manufacturing_hours_overall
-- KPI 2 Average Manufacturing Hours = SUM(actual_hours) / SUM(units_produced). Filter: units_produced > 0 (zero-unit records excluded).
SELECT CAST(SUM(actual_hours) AS DOUBLE) / NULLIF(SUM(units_produced), 0) AS avg_manufacturing_hours
FROM fact_production
WHERE units_produced > 0;

-- name: kpi2_avg_manufacturing_hours_by_plant_model
SELECT p.plant_name, v.model_name,
       CAST(SUM(f.actual_hours) AS DOUBLE) / NULLIF(SUM(f.units_produced), 0) AS avg_manufacturing_hours
FROM fact_production f
JOIN dim_plant p   ON f.plant_key = p.plant_key
JOIN dim_vehicle v ON f.vehicle_key = v.vehicle_key
WHERE f.units_produced > 0
GROUP BY p.plant_name, v.model_name
ORDER BY p.plant_name, v.model_name;
