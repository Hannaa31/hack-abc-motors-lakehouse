"""Silver step 1 - standardization: trim, case, type conversion.

Every ``standardize_*`` function returns typed canonical columns plus
``_reasons`` (array of type-conversion errors).  Nothing is dropped here.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F

from ..contracts import META_COLS, SOURCES

TS_RE = r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d{1,6})?)?)?$"   # fractional seconds kept (microsecond precision)
DATE_RE = r"^\d{4}-\d{2}-\d{2}$"
INT_RE = r"^[+-]?\d+(\.0+)?$"
DEC_RE = r"^[+-]?(\d+(\.(\d{0,2}0*)?)?|\.\d{1,2}0*)$"   # at most 2 significant decimals: never silently rounded into Decimal(18,2)
STATUS_MAP = {"completed": "Completed", "complete": "Completed", "in progress": "In Progress", "in_progress": "In Progress",
              "inprogress": "In Progress", "planned": "Planned", "cancelled": "Cancelled", "canceled": "Cancelled"}


def clean(c: Column) -> Column:
    """Trim; blank string -> NULL."""
    t = F.trim(c.cast("string"))
    return F.when(t == "", F.lit(None)).otherwise(t)


def norm_vin(c: Column) -> Column:
    t = F.upper(F.regexp_replace(c.cast("string"), r"\s+", ""))
    return F.when(t == "", F.lit(None)).otherwise(t)


def _typed(raw: Column, kind: str) -> Column:
    if kind == "str":
        return raw
    if kind == "code":
        return F.upper(raw)
    if kind == "title":
        return F.initcap(raw)
    if kind == "vin":
        return raw  # already normalised by norm_vin
    if kind == "ts":
        return F.when(raw.rlike(TS_RE), raw.cast("timestamp"))
    if kind == "date":
        return F.when(raw.rlike(DATE_RE), raw.cast("date"))
    if kind == "int":
        return F.when(raw.rlike(INT_RE), raw.cast("decimal(18,0)").cast("long"))
    if kind.startswith("dec"):
        return F.when(raw.rlike(DEC_RE), raw.cast("decimal(18,2)"))
    if kind == "status":
        m = F.create_map(*[x for kv in STATUS_MAP.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
        return F.coalesce(m[F.lower(raw)], raw)  # unknown statuses are kept and flagged by validation
    raise ValueError(kind)


def mapped_raw(df: DataFrame, source: str) -> DataFrame:
    """Apply the explicit source->canonical column mapping (raw names -> canonical).

    Missing optional columns become NULL strings; ``raw_record`` keeps the
    original record as JSON for quarantine traceability.
    """
    spec = SOURCES[source]["mapping"]
    original = [c for c in df.columns if c not in META_COLS]
    cols = []
    for canon, candidates in spec.items():
        found = next((c for c in candidates if c in df.columns), None)
        cols.append((F.col(f"`{found}`") if found else F.lit(None).cast("string")).alias(canon))
    meta = [F.col(c) for c in META_COLS if c in df.columns]
    return df.select(*cols, *meta, F.to_json(F.struct(*[F.col(f"`{c}`") for c in original])).alias("raw_record"))


def standardize(df: DataFrame, spec: dict[str, str]) -> DataFrame:
    """Convert columns per ``spec`` {column: kind}; collect conversion errors.

    ``_reasons`` is computed from the RAW values first (a value that is present
    but cannot be converted is an INVALID_<COL>), then the columns are replaced
    by their typed versions.
    """
    errs, typed_cols = [], {}
    for col, kind in spec.items():
        raw = norm_vin(F.col(col)) if kind == "vin" else clean(F.col(col))
        t = _typed(raw, kind)
        errs.append(F.when(raw.isNotNull() & t.isNull(), F.lit(f"INVALID_{col.upper()}")))
        typed_cols[col] = t
    df = df.withColumn("_reasons", F.filter(F.array(*errs), lambda x: x.isNotNull()))
    for col, t in typed_cols.items():
        df = df.withColumn(col, t)
    if "_corrupt_record" in df.columns:
        df = df.withColumn("_reasons", F.when(F.col("_corrupt_record").isNotNull(),
                                              F.array_union(F.col("_reasons"), F.array(F.lit("MALFORMED_ROW")))).otherwise(F.col("_reasons")))
    return df


SPECS: dict[str, dict[str, str]] = {
    "vehicle_master": {"vin": "vin", "model_code": "code", "variant": "title", "engine_type": "str", "fuel_type": "title", "model_year": "int"},
    "model_catalog": {"model_code": "code", "model_name": "str", "body_type": "str", "engine_type": "str", "fuel_type": "title"},
    "plant_master": {"plant_code": "code", "plant_name": "str", "city": "str", "state": "str", "country": "str", "capacity": "int"},
    "dealer_master": {"dealer_code": "code", "dealer_name": "str", "region": "str", "city": "str", "state": "str"},
    "calendar": {"date_key": "int", "full_date": "date", "day": "int", "month": "int", "quarter": "int", "year": "int", "week": "int", "day_name": "str"},
    "defect_master": {"defect_code": "code", "defect_category": "str", "severity": "str", "defect_description": "str"},
    "production_snapshot": {"production_order_id": "code", "vin": "vin", "plant_code": "code", "planned_start": "ts", "planned_completion": "ts",
                            "actual_start": "ts", "actual_completion": "ts", "status": "status", "units_produced": "int",
                            "standard_hours": "dec", "actual_hours": "dec"},
    "production_cdc": {"change_timestamp": "ts", "operation": "code", "production_order_id": "code", "vin": "vin", "plant_code": "code",
                       "completion_date": "date", "units_produced": "int", "actual_hours": "dec", "rework_hours": "dec",
                       "defect_count": "int", "primary_defect_code": "code", "first_pass_flag": "int", "source_batch_label": "str",
                       "change_sequence": "int"},
    "sales_snapshot": {"invoice_id": "code", "line_no": "int", "vin": "vin", "dealer_code": "code", "invoice_date": "date", "units_sold": "int",
                       "gross_amount": "dec", "discount_amount": "dec", "net_sales_amount": "dec", "currency": "code"},
    "sales_cdc": {"change_timestamp": "ts", "operation": "code", "invoice_id": "code", "line_no": "int", "vin": "vin", "dealer_code": "code",
                  "invoice_date": "date", "units_sold": "int", "gross_amount": "dec", "discount_amount": "dec",
                  "net_sales_amount": "dec", "currency": "code", "source_batch_label": "str", "change_sequence": "int"},
    "quality_inspection": {"inspection_id": "code", "vin": "vin", "production_order_id": "code", "defect_count": "int",
                           "inspection_outcome": "code", "rework_hours": "dec", "inspection_ts": "ts", "defect_code": "code"},
}


def standardize_source(df_bronze: DataFrame, source: str) -> DataFrame:
    return standardize(mapped_raw(df_bronze, source), SPECS[source])
