"""Source-to-target reconciliation.

The "source" side is an *independent replay of the raw Bronze rows* (latest
version per key, rows quarantined as invalid/conflicting excluded) so the checks
do not simply re-use Silver's own logic.  A batch is only SUCCESS when every
mandatory check passes.
"""
from __future__ import annotations

import json
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .audit import iso, read_audit, utcnow
from .config import Config
from .contracts import GOLD_KEYS, GOLD_TABLES, NO_DEFECT_KEY, SOURCES, UNKNOWN_KEY
from .silver.standardize import clean, norm_vin
from .storage import Storage
from .table_store import TableStore

PASS, FAIL, NA, WARN = "PASS", "FAIL", "NOT_APPLICABLE", "WARN"


class ReconciliationError(RuntimeError):
    pass


def _chk(checks: list, cid: str, domain: str, desc: str, expected, actual, mandatory: bool = True, status: str | None = None) -> None:
    ok = (expected == actual) if status is None else status == PASS
    checks.append({"id": cid, "domain": domain, "description": desc, "expected": str(expected), "actual": str(actual),
                   "mandatory": mandatory, "status": status or (PASS if ok else (FAIL if mandatory else WARN))})


def _bronze_upto(spark: SparkSession, cfg: Config, source: str, batch_id: str) -> DataFrame | None:
    from .bronze.ingest import committed_bronze_paths, read_committed
    df = read_committed(spark, committed_bronze_paths(cfg, source, upto_batch=batch_id))      # committed versions only
    return df.filter(F.col("_batch_id") <= batch_id) if df is not None else None


def _quarantined(spark: SparkSession, cfg: Config, source: str, batch_id: str, types=("INVALID", "CONFLICT")) -> DataFrame | None:
    path = cfg.layer_uri("quarantine", source)
    if not Storage.is_s3(path) and not __import__("os").path.isdir(path):
        return None
    q = spark.read.option("recursiveFileLookup", "true").parquet(path)
    return q.filter(F.col("reject_type").isin(*types) & (F.col("batch_id") <= batch_id)).select(
        F.col("batch_id").alias("_batch_id"), F.col("source_file").alias("_source_file"), F.col("row_number").alias("_row_number"))


def _replay(spark: SparkSession, cfg: Config, sources: list[str], batch_id: str, keys_expr: dict) -> DataFrame | None:
    frames = []
    for s in sources:
        df = _bronze_upto(spark, cfg, s, batch_id)
        if df is None:
            continue
        q = _quarantined(spark, cfg, s, batch_id)
        if q is not None:
            df = df.join(q, ["_batch_id", "_source_file", "_row_number"], "left_anti")
        frames.append(df.withColumn("_src", F.lit(s)))
    if not frames:
        return None
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f, allowMissingColumns=True)
    return out


def _latest(df: DataFrame, keys: list[str]) -> DataFrame:
    # same definition as silver.cdc.version_expr: typed timestamp (microseconds) + optional source sequence + batch
    from .silver.cdc import NO_TS, TS_FMT
    ts = (F.coalesce(F.date_format(F.to_timestamp(F.col("change_timestamp")), TS_FMT), F.lit(NO_TS))
          if "change_timestamp" in df.columns else F.lit(NO_TS))
    seq_col = next((c for c in SOURCES["production_cdc"]["mapping"]["change_sequence"] if c in df.columns), None)
    seq = F.lpad(F.coalesce(F.col(seq_col).cast("string"), F.lit("0")), 20, "0") if seq_col else F.lit("0" * 20)
    df = df.withColumn("_ver", F.concat(ts, F.lit("|"), seq, F.lit("|"), F.col("_batch_id")))
    w = Window.partitionBy(*keys).orderBy(F.col("_ver").desc(), F.col("_row_number").desc())
    return df.withColumn("_rk", F.row_number().over(w)).filter("_rk = 1")


def source_production_completed(spark, cfg, batch_id) -> int | None:
    raw = _replay(spark, cfg, ["production_snapshot", "production_cdc"], batch_id, {})
    if raw is None:
        return None
    for c in ("operation", "status", "change_timestamp"):
        if c not in raw.columns:
            raw = raw.withColumn(c, F.lit(None).cast("string"))
    raw = (raw.withColumn("production_order_id", F.upper(clean(F.col("production_order_id")))).withColumn("vin", norm_vin(F.col("vin")))
           .withColumn("change_timestamp", F.regexp_replace(F.col("change_timestamp"), "T", " ")))
    lat = _latest(raw, ["production_order_id", "vin"])
    op = F.upper(F.coalesce(F.col("operation"), F.lit("SNAPSHOT")))
    completed = ((F.col("_src") == "production_snapshot") & (F.lower(F.trim(F.col("status"))) == "completed")) | ((F.col("_src") == "production_cdc") & (op != "DELETE"))
    return lat.filter((op != "DELETE") & completed).count()


def source_sales(spark, cfg, batch_id) -> DataFrame | None:
    raw = _replay(spark, cfg, ["sales_snapshot", "sales_cdc"], batch_id, {})
    if raw is None:
        return None
    for c in ("operation", "change_timestamp", "invoice_line_no", "quantity", "units_sold", "gross_sales_amount", "gross_amount"):
        if c not in raw.columns:
            raw = raw.withColumn(c, F.lit(None).cast("string"))
    raw = (raw.withColumn("invoice_id", F.upper(clean(F.col("invoice_id")))).withColumn("line_no", F.coalesce("invoice_line_no", F.lit(None)).cast("int"))
           .withColumn("change_timestamp", F.regexp_replace(F.col("change_timestamp"), "T", " ")))
    lat = _latest(raw, ["invoice_id", "line_no"])
    op = F.upper(F.coalesce(F.col("operation"), F.lit("SNAPSHOT")))
    live = lat.filter(op != "DELETE")
    return live.select("invoice_id", "line_no", F.col("invoice_date").cast("date").alias("invoice_date"),
                       F.upper(F.trim("currency")).alias("currency"),
                       F.coalesce("units_sold", "quantity").cast("int").alias("units"),
                       F.coalesce("gross_amount", "gross_sales_amount").cast("decimal(18,2)").alias("gross"),
                       F.col("discount_amount").cast("decimal(18,2)").alias("discount"),
                       F.col("net_sales_amount").cast("decimal(18,2)").alias("net"))


def _by_date_ccy(df: DataFrame, date_col: str, ccy_col: str, net_col: str) -> dict:
    rows = df.groupBy(date_col, ccy_col).agg(F.sum(net_col).alias("n"), F.count("*").alias("c")).collect()
    return {f"{r[date_col]}|{r[ccy_col]}": [int(r["c"]), str(r["n"] or Decimal(0))] for r in rows}


def _horizon(cfg: Config, st: Storage, batch_id: str) -> str:
    """Silver/Gold always hold the CURRENT state (every batch processed so far), so the independent
    source replay must run to the same horizon: the newest processed batch id, never earlier than this one.
    (Re-running an old batch after newer ones must therefore still reconcile.)"""
    try:
        ids = [d.rstrip("/").split("batch_id=")[-1] for d in st.list_dirs(cfg.layer_uri("audit", "pipeline_audit"))
               if any("gold__fact_sales" in u for u, _ in st.list_files(d))]      # only batches that reached Gold
    except Exception:
        ids = []
    return max([batch_id] + [i for i in ids if i.startswith("batch_")])


def reconcile_batch(spark: SparkSession, cfg: Config, store: TableStore, batch_id: str,
                    expected_counts: dict | None = None) -> dict:
    st = Storage()
    horizon = _horizon(cfg, st, batch_id)
    checks: list[dict] = []
    audits = read_audit(cfg, st, batch_id)
    by = {(a["layer"], a["source_name"]): a for a in audits}

    # ---- R1 record-count identity: read = valid + rejected + duplicated (per silver source)
    for (layer, src), a in sorted(by.items()):
        if layer == "silver" and src in SOURCES:        # derived tables (quality_by_order) have no Bronze source
            tot = a["records_valid"] + a["records_rejected"] + a["records_duplicated"]
            _chk(checks, f"IDENTITY_{src}", "incremental", f"{src}: read = valid + rejected + duplicated", a["records_read"], tot)
    # bronze rows landed == silver rows read
    for (layer, src), a in sorted(by.items()):
        if layer == "silver" and src in SOURCES:
            from .bronze.ingest import read_bronze
            b = read_bronze(spark, cfg, src, batch_id)
            _chk(checks, f"BRONZE_VS_SILVER_{src}", "incremental", f"{src}: bronze rows == rows read by silver", b.count() if b is not None else 0, a["records_read"])

    po, sl = store.read("silver", "production_order"), store.read("silver", "sales_invoice_line")
    gp, gs = store.read("gold", "fact_production"), store.read("gold", "fact_sales")

    # ---- production
    src_n = source_production_completed(spark, cfg, horizon)
    if po is not None and gp is not None:
        live = po.filter(~F.col("is_deleted") & (F.col("status") == "Completed") & F.col("completion_date").isNotNull())
        s_n, g_n = live.count(), gp.count()
        if src_n is not None:
            _chk(checks, "PROD_SOURCE_VS_SILVER", "production", "completed production orders: source replay vs silver valid", src_n, s_n)
        _chk(checks, "PROD_SILVER_VS_GOLD", "production", "completed production orders: silver vs gold fact_production", s_n, g_n)
        sums = lambda d, c: d.agg(F.sum(c)).first()[0] or 0  # noqa: E731
        _chk(checks, "PROD_UNITS_SILVER_VS_GOLD", "production", "SUM(units_produced) silver vs gold", sums(live, "units_produced"), sums(gp, "units_produced"))
        _chk(checks, "PROD_HOURS_SILVER_VS_GOLD", "production", "SUM(actual_hours) silver vs gold", sums(live, "actual_hours"), sums(gp, "actual_hours"))
        qa = store.read("silver", "quality_by_order")
        s_q = live.join(qa.select("production_order_id", "vin", F.col("defect_count").alias("_qd")), ["production_order_id", "vin"], "left") if qa is not None else live.withColumn("_qd", F.lit(None))
        s_q = s_q.filter(F.coalesce(F.col("defect_count"), F.col("_qd")).isNotNull()).count()
        _chk(checks, "QUALITY_INSPECTED_SILVER_VS_GOLD", "quality", "inspected completed orders (defect_count present): silver vs gold",
             s_q, gp.filter(F.col("defect_count").isNotNull()).count())

    # ---- sales
    ss = source_sales(spark, cfg, horizon)
    if sl is not None and gs is not None:
        slive = sl.filter(~F.col("is_deleted"))
        dd = store.read("gold", "dim_date")
        sd = slive.withColumn("_nat", F.date_format("invoice_date", "yyyyMMdd").cast("long"))
        if dd is not None:
            sd = sd.join(dd.select(F.col("date_key").alias("_nat"), F.col("date_key").alias("_dk")), "_nat", "left")
        else:
            sd = sd.withColumn("_dk", F.lit(None))
        sd = sd.withColumn("date_key", F.coalesce("_dk", F.lit(UNKNOWN_KEY)))
        _chk(checks, "SALES_SILVER_VS_GOLD_COUNT", "sales", "invoice lines: silver posted vs gold fact_sales", slive.count(), gs.count())
        _chk(checks, "SALES_SILVER_VS_GOLD_BY_DATE_CCY", "sales", "invoice-line count and SUM(net) by date_key and currency: silver vs gold",
             _by_date_ccy(sd, "date_key", "currency", "net_sales_amount"), _by_date_ccy(gs, "date_key", "currency", "net_sales_amount"))
        if ss is not None:
            _chk(checks, "SALES_SOURCE_VS_SILVER_COUNT", "sales", "invoice lines: source replay vs silver posted", ss.count(), slive.count())
            _chk(checks, "SALES_SOURCE_VS_SILVER_BY_DATE_CCY", "sales", "count and SUM(net) by invoice_date and currency: source replay vs silver",
                 _by_date_ccy(ss, "invoice_date", "currency", "net"), _by_date_ccy(slive, "invoice_date", "currency", "net_sales_amount"))

    # ---- quality inspection source
    qsrc = by.get(("silver", "quality_inspection"))
    if qsrc is None:
        _chk(checks, "QUALITY_INSPECTION_SOURCE", "quality", "no quality_inspection source in this batch", "-", "-", mandatory=False, status=NA)
    else:
        _chk(checks, "QUALITY_SOURCE_ACCOUNTING", "quality", "inspections: read = valid + quarantined + duplicates",
             qsrc["records_read"], qsrc["records_valid"] + qsrc["records_rejected"] + qsrc["records_duplicated"])

    # ---- gold integrity (model shape, grain, RI, special members)
    for t in GOLD_TABLES:
        df = store.read("gold", t)
        _chk(checks, f"EXISTS_{t}", "gold_integrity", f"{t} exists", True, df is not None)
        if df is None:
            continue
        keys = GOLD_KEYS[t]
        _chk(checks, f"GRAIN_{t}", "gold_integrity", f"{t}: one row per {'+'.join(keys)}", 0, df.count() - df.select(*keys).distinct().count())
    dims = {"vehicle": ("vehicle_key", "dim_vehicle"), "plant": ("plant_key", "dim_plant"), "date": ("date_key", "dim_date"),
            "defect": ("defect_key", "dim_defect"), "dealer": ("dealer_key", "dim_dealer")}
    for fact, fdf, cols in (("fact_production", gp, ["vehicle", "plant", "date", "defect"]), ("fact_sales", gs, ["vehicle", "dealer", "date"])):
        if fdf is None:
            continue
        for d in cols:
            kc, dt = dims[d]
            dim = store.read("gold", dt)
            if dim is None:
                continue
            orphan = fdf.join(dim.select(kc), kc, "left_anti").count()
            _chk(checks, f"RI_{fact}_{kc}", "gold_integrity", f"{fact}.{kc} -> {dt} (no orphan keys)", 0, orphan)
            unk = fdf.filter(F.col(kc) == UNKNOWN_KEY).count()
            if kc != "defect_key":
                _chk(checks, f"UNKNOWN_{fact}_{kc}", "late_arriving", f"{fact}.{kc} rows on UNKNOWN member (pending back-fill)", 0, unk, mandatory=False)
    dd = store.read("gold", "dim_defect")
    if dd is not None:
        _chk(checks, "NO_DEFECT_MEMBER", "gold_integrity", "dim_defect has the 'No Defect' member (key 0, code NONE)", True,
             dd.filter((F.col("defect_key") == NO_DEFECT_KEY) & (F.col("defect_code") == "NONE") & (F.col("defect_category") == "No Defect")).count() == 1)

    # ---- incremental counts
    inc: dict = {}
    for (layer, src), a in sorted(by.items()):
        if layer in ("silver", "gold") and src != "referential_integrity":
            inc[f"{layer}.{src}"] = {k: a[k] for k in ("records_read", "records_valid", "records_rejected", "records_inserted",
                                                      "records_updated", "records_deleted", "records_duplicated", "records_unchanged", "records_stale")}
    exp = (expected_counts or {}).get(batch_id)
    if exp:
        for tbl, e in exp.items():
            g = by.get(("gold", tbl))
            for k, v in e.items():
                _chk(checks, f"EXPECTED_{tbl}_{k}", "incremental", f"gold {tbl} {k} vs supplied README expectation", v, g.get(f"records_{k}") if g else None)
    else:
        _chk(checks, "EXPECTED_COUNTS", "incremental", "no expected counts supplied for this batch", "-", "-", mandatory=False, status=NA)

    failed = [c for c in checks if c["status"] == FAIL]
    report = {"batch_id": batch_id, "generated_at_utc": iso(utcnow()), "overall_status": "FAIL" if failed else "PASS",
              "checks_total": len(checks), "checks_failed": len(failed), "checks_warn": len([c for c in checks if c["status"] == WARN]),
              "incremental_counts": inc, "checks": checks}
    base = cfg.layer_uri("audit", "reconciliation", f"batch_id={batch_id}")
    st.write_text(f"{base}/reconciliation.json", json.dumps(report, indent=2, default=str))
    st.write_text(f"{base}/reconciliation.md", render_markdown(report))
    return report


def render_markdown(r: dict) -> str:
    lines = [f"# Reconciliation - {r['batch_id']}", "", f"**Overall: {r['overall_status']}**  "
             f"({r['checks_total']} checks, {r['checks_failed']} failed, {r['checks_warn']} warnings)  ", f"Generated {r['generated_at_utc']}", "",
             "| Status | Domain | Check | Expected | Actual |", "|---|---|---|---|---|"]
    for c in r["checks"]:
        e, a = c["expected"][:60], c["actual"][:60]
        lines.append(f"| {c['status']} | {c['domain']} | {c['description']} | {e} | {a} |")
    lines += ["", "## Incremental counts (per layer/source)", "", "| Layer.source | read | valid | rejected | inserted | updated | deleted | duplicated | unchanged | stale |", "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for k, v in r["incremental_counts"].items():
        lines.append(f"| {k} | " + " | ".join(str(v[x]) for x in ("records_read", "records_valid", "records_rejected", "records_inserted", "records_updated", "records_deleted", "records_duplicated", "records_unchanged", "records_stale")) + " |")
    return "\n".join(lines) + "\n"
