-- ABC Motors | Sales and Distribution KPIs (Athena engine 3)
-- Grain of fact_sales: one row per invoice_id + line_no (posted lines only: cancelled invoices are
-- removed from Gold; returns are negative units_sold).  Single reporting currency (INR) - no FX applied.

-- name: kpi6_total_vehicles_sold_overall
-- KPI 6 Total Vehicles Sold = SUM(units_sold) (net of returns).
SELECT SUM(units_sold) AS total_vehicles_sold FROM fact_sales;

-- name: kpi6_total_vehicles_sold_by_model_dealer_region_month
SELECT d.year, d.month, v.model_name, dl.dealer_name, dl.region, SUM(f.units_sold) AS total_vehicles_sold
FROM fact_sales f
JOIN dim_date d    ON f.date_key = d.date_key
JOIN dim_vehicle v ON f.vehicle_key = v.vehicle_key
JOIN dim_dealer dl ON f.dealer_key = dl.dealer_key
GROUP BY d.year, d.month, v.model_name, dl.dealer_name, dl.region
ORDER BY d.year, d.month, v.model_name, dl.dealer_name;

-- name: kpi7_net_revenue_by_currency
-- KPI 7 Net Revenue = SUM(net_sales_amount).
SELECT currency, SUM(net_sales_amount) AS net_revenue FROM fact_sales GROUP BY currency;

-- name: kpi7_net_revenue_by_month
SELECT d.year, d.month, f.currency, SUM(f.net_sales_amount) AS net_revenue
FROM fact_sales f JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month, f.currency ORDER BY d.year, d.month;

-- name: kpi8_average_selling_price
-- KPI 8 Average Selling Price = SUM(net_sales_amount) / SUM(units_sold). Filter: positive (units_sold > 0) completed sales only.
SELECT currency, CAST(SUM(net_sales_amount) AS DOUBLE) / NULLIF(SUM(units_sold), 0) AS average_selling_price
FROM fact_sales
WHERE units_sold > 0
GROUP BY currency;

-- name: kpi9_discount_rate
-- KPI 9 Discount Rate (%) = 100 * SUM(discount_amount) / SUM(gross_amount).
SELECT currency, 100.0 * SUM(discount_amount) / NULLIF(SUM(gross_amount), 0) AS discount_rate_pct
FROM fact_sales
GROUP BY currency;

-- name: kpi10_production_to_sale_lead_time_detail
-- KPI 10 Production-to-Sale Lead Time = invoice date - actual production completion date, per sold VIN.
-- No double counting: ONE row per VIN = first positive sale (earliest invoice) vs latest completed production
-- of that VIN, so returned / re-sold VINs are counted once.  UNKNOWN vehicles (key -1) are excluded.
WITH prod AS (
  SELECT f.vehicle_key, MAX(d.full_date) AS completion_date
  FROM fact_production f JOIN dim_date d ON f.date_key = d.date_key
  WHERE f.vehicle_key <> -1 AND f.units_produced > 0
  GROUP BY f.vehicle_key
), first_sale AS (
  SELECT s.vehicle_key, MIN(d.full_date) AS invoice_date
  FROM fact_sales s JOIN dim_date d ON s.date_key = d.date_key
  WHERE s.vehicle_key <> -1 AND s.units_sold > 0
  GROUP BY s.vehicle_key
)
SELECT v.vin, p.completion_date, fs.invoice_date, date_diff('day', p.completion_date, fs.invoice_date) AS lead_time_days
FROM first_sale fs
JOIN prod p        ON p.vehicle_key = fs.vehicle_key
JOIN dim_vehicle v ON v.vehicle_key = fs.vehicle_key
ORDER BY v.vin;

-- name: kpi10_production_to_sale_lead_time_avg
WITH prod AS (
  SELECT f.vehicle_key, MAX(d.full_date) AS completion_date
  FROM fact_production f JOIN dim_date d ON f.date_key = d.date_key
  WHERE f.vehicle_key <> -1 AND f.units_produced > 0
  GROUP BY f.vehicle_key
), first_sale AS (
  SELECT s.vehicle_key, MIN(d.full_date) AS invoice_date
  FROM fact_sales s JOIN dim_date d ON s.date_key = d.date_key
  WHERE s.vehicle_key <> -1 AND s.units_sold > 0
  GROUP BY s.vehicle_key
)
SELECT AVG(CAST(date_diff('day', p.completion_date, fs.invoice_date) AS DOUBLE)) AS avg_lead_time_days,
       COUNT(*) AS sold_vins_with_production,
       SUM(CASE WHEN fs.invoice_date < p.completion_date THEN 1 ELSE 0 END) AS invoice_before_completion_anomalies
FROM first_sale fs JOIN prod p ON p.vehicle_key = fs.vehicle_key;
