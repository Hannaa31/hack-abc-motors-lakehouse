"""Gold + KPI business-correctness tests (use the 3-batch sample pipeline run)."""
import pandas as pd
import pytest
from decimal import Decimal
from pyspark.sql import functions as F

from abc_motors import kpi
from abc_motors.contracts import GOLD_KEYS, GOLD_TABLES
from conftest import BATCHES, SAMPLE

pytestmark = pytest.mark.slow


def g(run, t):
    return run["store"].read("gold", t)


def test_exactly_five_dimensions_and_two_facts(pipeline_run):
    assert len(GOLD_TABLES) == 7
    present = sorted(p.name for p in __import__("pathlib").Path(pipeline_run["cfg"].layer_uri("gold")).iterdir() if p.is_dir())
    assert present == sorted(GOLD_TABLES)


def test_dimension_business_keys_unique_and_required_columns(pipeline_run):
    need = {"dim_date": ["date_key", "full_date", "day", "month", "quarter", "year", "week"],
            "dim_vehicle": ["vehicle_key", "vin", "model_code", "model_name", "variant", "fuel_type", "model_year"],
            "dim_plant": ["plant_key", "plant_code", "plant_name", "city", "state", "country", "capacity"],
            "dim_dealer": ["dealer_key", "dealer_code", "dealer_name", "region", "city", "state"],
            "dim_defect": ["defect_key", "defect_code", "defect_category", "severity", "defect_description"]}
    for t, cols in need.items():
        df = g(pipeline_run, t)
        assert set(cols) <= set(df.columns), t
        keycol = cols[0]
        assert df.count() == df.select(keycol).distinct().count() == df.select(*GOLD_KEYS[t]).distinct().count(), t
    assert g(pipeline_run, "dim_vehicle").filter("vehicle_key > 0").count() == 20
    assert g(pipeline_run, "dim_date").filter("date_key > 0").count() == 75


def test_surrogate_keys_are_stable_across_incremental_batches(pipeline_run):
    now = {r["vin"]: r["vehicle_key"] for r in g(pipeline_run, "dim_vehicle").collect()}
    for vin, key in pipeline_run["vehicle_keys_b1"].items():
        assert now[vin] == key
    keys = sorted(k for k in now.values() if k > 0)
    assert keys == list(range(1, 21))                                    # dense, deterministic allocation


def test_unknown_and_no_defect_members(pipeline_run):
    d = {r["defect_code"]: r for r in g(pipeline_run, "dim_defect").collect()}
    assert d["NONE"]["defect_key"] == 0 and d["NONE"]["defect_category"] == "No Defect"
    assert d["UNKNOWN"]["defect_key"] == -1
    assert d["PAINT"]["defect_key"] > 0 and d["PAINT"]["defect_category"] == "UNCLASSIFIED"      # no invented classification
    assert d["PAINT"]["severity"] == "UNKNOWN"
    for dim, k in (("dim_vehicle", "vehicle_key"), ("dim_plant", "plant_key"), ("dim_dealer", "dealer_key"), ("dim_date", "date_key")):
        assert g(pipeline_run, dim).filter(F.col(k) == -1).count() == 1


def test_fact_grain_and_referential_integrity(pipeline_run):
    fp, fs = g(pipeline_run, "fact_production"), g(pipeline_run, "fact_sales")
    assert fp.count() == fp.select("production_order_id", "vin").distinct().count() == 19
    assert fs.count() == fs.select("invoice_id", "line_no").distinct().count() == 15
    for fact, dims in ((fp, [("vehicle_key", "dim_vehicle"), ("plant_key", "dim_plant"), ("date_key", "dim_date"), ("defect_key", "dim_defect")]),
                       (fs, [("vehicle_key", "dim_vehicle"), ("dealer_key", "dim_dealer"), ("date_key", "dim_date")])):
        for k, d in dims:
            assert fact.join(g(pipeline_run, d).select(k), k, "left_anti").count() == 0
            if k != "defect_key":
                assert fact.filter(F.col(k) == -1).count() == 0           # all references resolved in the sample
    fpd = fp.filter("defect_key = -1")                                    # -1 defect = "not inspected" (15 Day-1 orders) - never confused with No Defect (0)
    assert fpd.count() == fpd.filter("defect_count is null").count() == 15
    assert dict(fs.dtypes)["net_sales_amount"].startswith("decimal(18,2)")


def test_cdc_results_in_gold_inserts_updates_deletes_applied(pipeline_run):
    fp = {r["production_order_id"]: r for r in g(pipeline_run, "fact_production").collect()}
    assert "PO00018" not in fp                                           # Day 3 delete
    assert fp["PO00019"]["defect_count"] == 0 and fp["PO00019"]["first_pass_flag"] == 1 and fp["PO00019"]["defect_key"] == 0   # genuine zero-defect
    assert fp["PO00020"]["actual_hours"] == Decimal("18.60") and fp["PO00020"]["defect_count"] == 2   # Day 2 insert then Day 3 update
    assert fp["PO00006"]["rework_hours"] == Decimal("1.50") and fp["PO00006"]["first_pass_flag"] == 0
    assert fp["PO00001"]["defect_count"] is None and fp["PO00001"]["first_pass_flag"] is None and fp["PO00001"]["rework_hours"] is None  # never inspected != zero
    assert fp["PO00001"]["defect_key"] == -1
    fs = {r["invoice_id"]: r for r in g(pipeline_run, "fact_sales").collect()}
    assert "INV00008" not in fs and "INV00010" not in fs                 # cancelled invoices are not posted sales
    assert fs["INV00005"]["discount_amount"] == Decimal("59000.00") and fs["INV00005"]["net_sales_amount"] == Decimal("1291000.00")
    assert fs["INV00014"]["discount_amount"] == Decimal("52000.00")      # Day 2 insert, Day 3 update
    for r in fs.values():
        assert r["gross_amount"] - r["discount_amount"] == r["net_sales_amount"]


def test_per_batch_gold_change_counts_match_the_supplied_readmes(pipeline_run):
    exp = pipeline_run["expected"]
    for b in BATCHES:
        gold = pipeline_run["results"][b]["stages"]["gold"]["tables"]
        for tbl, e in exp[b].items():
            got = {k: gold[tbl][f"records_{k}"] for k in e}
            assert got == e, (b, tbl)
        assert pipeline_run["results"][b]["stages"]["reconcile"]["overall_status"] == "PASS"


# ---------------------------------------------------------------- KPIs vs an independent pandas replay of the raw CSVs
def _replay():
    rd = lambda b, f: pd.read_csv(SAMPLE / b / f, dtype=str, keep_default_na=False)  # noqa: E731
    po = {}
    for _, r in rd(BATCHES[0], "production_orders_cdc.csv").iterrows():
        if r.status == "Completed":
            po[(r.production_order_id, r.vin)] = dict(vin=r.vin, units=1, hours=float(r.actual_hours), rework=None, defects=None, fp=None, done=r.actual_completion[:10])
    for b, f in ((BATCHES[1], "fact_production_day2_incremental.csv"), (BATCHES[2], "fact_production_day3_incremental.csv")):
        for _, r in rd(b, f).iterrows():
            k = (r.production_order_id, r.vin)
            if r.operation == "DELETE":
                po.pop(k, None)
            else:
                po[k] = dict(vin=r.vin, units=int(r.units_produced), hours=float(r.actual_hours), rework=float(r.rework_hours), defects=int(r.defect_count), fp=int(r.first_pass_flag), done=r.completion_date)
    sales = {}
    for _, r in rd(BATCHES[0], "dealer_sales.csv").iterrows():
        sales[(r.invoice_id, r.invoice_line_no)] = dict(vin=r.vin, date=r.invoice_date, units=int(r.quantity), gross=float(r.gross_sales_amount), disc=float(r.discount_amount), net=float(r.net_sales_amount))
    for b, f in ((BATCHES[1], "fact_sales_day2_incremental.csv"), (BATCHES[2], "fact_sales_day3_incremental.csv")):
        for _, r in rd(b, f).iterrows():
            k = (r.invoice_id, r.invoice_line_no)
            if r.operation == "DELETE":
                sales.pop(k, None)
            else:
                sales[k] = dict(vin=r.vin, date=r.invoice_date, units=int(r.units_sold), gross=float(r.gross_amount), disc=float(r.discount_amount), net=float(r.net_sales_amount))
    return pd.DataFrame(po.values()), pd.DataFrame(sales.values())


def test_all_ten_kpis_match_independent_calculation(pipeline_run, spark):
    p, s = _replay()
    k = kpi.run_all(spark, pipeline_run["cfg"])
    one = lambda name, col: list(k[name][0].values())[0] if col is None else k[name][0][col]  # noqa: E731
    near = lambda a, b: abs(float(a) - float(b)) < 1e-6  # noqa: E731
    insp = p.dropna(subset=["defects"])
    assert one("kpi1_production_volume_overall", "production_volume") == p.units.sum() == 19
    assert near(one("kpi2_avg_manufacturing_hours_overall", "avg_manufacturing_hours"), p.hours.sum() / p.units.sum())
    assert near(one("kpi3_first_pass_yield_overall", "first_pass_yield_pct"), 100 * insp.fp.sum() / len(insp)) and len(insp) == 4
    assert near(one("kpi4_defects_per_100_vehicles_overall", "defects_per_100_vehicles"), 100 * insp.defects.sum() / insp.units.sum())
    assert near(one("kpi5_rework_hours_per_vehicle_overall", "rework_hours_per_vehicle"), insp.rework.sum() / insp.units.sum())
    assert one("kpi6_total_vehicles_sold_overall", "total_vehicles_sold") == s.units.sum() == 15
    assert near(one("kpi7_net_revenue_by_currency", "net_revenue"), s.net.sum())
    pos = s[s.units > 0]
    assert near(one("kpi8_average_selling_price", "average_selling_price"), pos.net.sum() / pos.units.sum())
    assert near(one("kpi9_discount_rate", "discount_rate_pct"), 100 * s.disc.sum() / s.gross.sum())
    first_sale = s.sort_values("date").groupby("vin").first().date
    done = p.groupby("vin").done.max()
    lead = (pd.to_datetime(first_sale) - pd.to_datetime(done.reindex(first_sale.index))).dt.days.dropna()
    assert near(one("kpi10_production_to_sale_lead_time_avg", "avg_lead_time_days"), lead.mean())
    assert one("kpi10_production_to_sale_lead_time_avg", "sold_vins_with_production") == len(lead)
    assert len(k["kpi10_production_to_sale_lead_time_detail"]) == len(lead)


def test_kpi_sql_files_are_safe_division_and_complete():
    text = "".join(f.read_text() for f in kpi.KPI_DIR.glob("*.sql"))
    names = [n for f in kpi.KPI_DIR.glob("*.sql") for n in kpi.parse_blocks(f.read_text())]
    for i in range(1, 11):
        assert any(n.startswith(f"kpi{i}_") for n in names), f"KPI {i} missing"
    import re
    for m in re.finditer(r"/\s*([^\s,;]+)", re.sub(r"--.*", "", text)):
        assert "NULLIF" in m.group(0) or "NULLIF" in text[m.start():m.start() + 40], m.group(0)
    assert {f.name for f in kpi.KPI_DIR.glob("*.sql")} == {"manufacturing_kpis.sql", "quality_kpis.sql", "sales_kpis.sql"}
