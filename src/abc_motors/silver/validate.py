"""Silver step 2 - business-rule validation.  Adds reasons, never drops rows."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F

VIN_RE = r"^[A-Z0-9]{17}$"
VALID_STATUS = ["Completed", "In Progress", "Planned", "Cancelled"]
CDC_OPS = ["INSERT", "UPDATE", "DELETE"]


def add_rules(df: DataFrame, rules: list[tuple[str, Column]]) -> DataFrame:
    """Append ``reason`` to ``_reasons`` whenever its condition is true."""
    extra = F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(reason)) for reason, cond in rules])
    return df.withColumn("_reasons", F.array_union(F.col("_reasons"), F.filter(extra, lambda x: x.isNotNull())))


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    ok = df.filter(F.size("_reasons") == 0)
    bad = df.filter(F.size("_reasons") > 0)
    return ok, bad


def _vin_rules(c: str = "vin") -> list[tuple[str, Column]]:
    return [("MISSING_VIN", F.col(c).isNull()), ("INVALID_VIN_FORMAT", F.col(c).isNotNull() & ~F.col(c).rlike(VIN_RE))]


def _missing(*cols: str) -> list[tuple[str, Column]]:
    # a value that was present but unparseable is reported as INVALID_<COL> by standardize, not as MISSING
    return [(f"MISSING_{c.upper()}", F.col(c).isNull() & ~F.array_contains(F.col("_reasons"), f"INVALID_{c.upper()}")) for c in cols]


def validate_reference(df: DataFrame, source: str) -> DataFrame:
    if source == "vehicle_master":
        r = _vin_rules() + _missing("model_code") + [("MODEL_YEAR_OUT_OF_RANGE", (F.col("model_year") < 1980) | (F.col("model_year") > 2100))]
    elif source == "model_catalog":
        r = _missing("model_code", "model_name")
    elif source == "plant_master":
        r = _missing("plant_code", "plant_name") + [("NEGATIVE_CAPACITY", F.col("capacity") < 0)]
    elif source == "dealer_master":
        r = _missing("dealer_code", "dealer_name")
    elif source == "calendar":
        r = _missing("date_key", "full_date") + [
            ("DATE_KEY_MISMATCH", F.col("date_key") != F.date_format("full_date", "yyyyMMdd").cast("long")),
            ("INVALID_MONTH", (F.col("month") < 1) | (F.col("month") > 12))]
    elif source == "defect_master":
        r = _missing("defect_code")
    else:
        raise ValueError(source)
    return add_rules(df, r)


def _is_delete() -> Column:
    return F.coalesce(F.col("operation") == "DELETE", F.lit(False))


def _scrub_delete_images(df: DataFrame, keep: set[str]) -> DataFrame:
    """A DELETE event only has to identify the record.  A present-but-unparseable NON-key value in its
    (optional) prior-value image must not block the deletion, so those INVALID_* reasons are dropped for
    DELETE rows.  Key / operation / version problems and MALFORMED_ROW are always kept."""
    kept = F.filter(F.col("_reasons"), lambda r: ~r.startswith("INVALID_") | r.isin(*sorted(keep)))
    return df.withColumn("_reasons", F.when(_is_delete(), kept).otherwise(F.col("_reasons")))


def _only_for_changes(rules: list[tuple[str, Column]]) -> list[tuple[str, Column]]:
    """Business-value rules apply to SNAPSHOT / INSERT / UPDATE rows only (never to DELETE)."""
    return [(r, c & ~_is_delete()) for r, c in rules]


def validate_production(df: DataFrame) -> DataFrame:
    """Operation-aware rules for the Day-1 snapshot and the fact-level CDC feed.

    * every row   : business key (production_order_id + vin), operation, change timestamp / sequence
    * not DELETE  : full business validation (plant, status, hours, quality ...)
    * DELETE      : key + operation + version only; a full prior-value image or a key-only event are both fine
    """
    is_cdc = F.col("operation").isin(*CDC_OPS)
    completed = F.col("status") == "Completed"
    any_missing_quality = (F.col("defect_count").isNull() | F.col("rework_hours").isNull()
                           | F.col("first_pass_flag").isNull() | F.col("primary_defect_code").isNull())
    df = _scrub_delete_images(df, {"INVALID_PRODUCTION_ORDER_ID", "INVALID_VIN", "INVALID_OPERATION", "INVALID_CHANGE_TIMESTAMP",
                                   "INVALID_CHANGE_SEQUENCE"})
    key_rules = (_missing("production_order_id") + _vin_rules() + [
        ("INVALID_OPERATION", F.col("operation").isNotNull() & ~F.col("operation").isin("SNAPSHOT", *CDC_OPS)),
        ("MISSING_CHANGE_TIMESTAMP", is_cdc & F.col("change_timestamp").isNull()),
        ("NEGATIVE_CHANGE_SEQUENCE", F.col("change_sequence") < 0),
    ])
    body = _missing("plant_code") + [
        ("MISSING_STATUS", F.col("status").isNull()),
        ("INVALID_STATUS", F.col("status").isNotNull() & ~F.col("status").isin(*VALID_STATUS)),
        ("COMPLETION_BEFORE_START", F.col("actual_completion") < F.col("actual_start")),
        ("PLANNED_COMPLETION_BEFORE_START", F.col("planned_completion") < F.col("planned_start")),
        ("NEGATIVE_UNITS_PRODUCED", F.col("units_produced") < 0),
        ("NEGATIVE_ACTUAL_HOURS", F.col("actual_hours") < 0),
        ("NEGATIVE_STANDARD_HOURS", F.col("standard_hours") < 0),
        ("NEGATIVE_REWORK_HOURS", F.col("rework_hours") < 0),
        ("NEGATIVE_DEFECT_COUNT", F.col("defect_count") < 0),
        ("INVALID_FIRST_PASS_FLAG", F.col("first_pass_flag").isNotNull() & ~F.col("first_pass_flag").isin(0, 1)),
        ("COMPLETED_WITHOUT_COMPLETION_DATE", completed & F.col("completion_date").isNull()),
        ("COMPLETED_UNITS_NOT_POSITIVE", completed & (F.col("units_produced").isNull() | (F.col("units_produced") < 1))),
        ("COMPLETED_WITHOUT_ACTUAL_HOURS", completed & F.col("actual_hours").isNull()),
        ("COMPLETED_ACTUAL_HOURS_NOT_POSITIVE", completed & (F.col("actual_hours") <= 0)),
        ("UNITS_ON_INCOMPLETE_ORDER", F.col("status").isin("In Progress", "Planned") & (F.col("units_produced") > 0)),
        # CDC INSERT/UPDATE rows must carry ALL quality measures (NULL = unknown is never turned into 0)
        ("INCOMPLETE_QUALITY_MEASURES", F.col("operation").isin("INSERT", "UPDATE") & any_missing_quality),
        ("FIRST_PASS_WITH_REWORK", (F.col("first_pass_flag") == 1) & (F.col("rework_hours") > 0)),
        ("DEFECT_CODE_INCONSISTENT", ((F.col("defect_count") > 0) & (F.col("primary_defect_code") == "NONE"))
         | ((F.col("defect_count") == 0) & F.col("primary_defect_code").isNotNull() & (F.col("primary_defect_code") != "NONE"))),
    ]
    return add_rules(df, key_rules + _only_for_changes(body))


def validate_sales(df: DataFrame, reporting_currency: str) -> DataFrame:
    """Operation-aware sales rules.  Business key = invoice_id + line_no.

    DELETE needs only the key, a valid operation and its version; VIN / dealer / amounts of the prior image
    are not required (a VIN that IS supplied must still be well-formed)."""
    df = _scrub_delete_images(df, {"INVALID_INVOICE_ID", "INVALID_LINE_NO", "INVALID_OPERATION", "INVALID_CHANGE_TIMESTAMP",
                                   "INVALID_CHANGE_SEQUENCE", "INVALID_VIN"})
    body = _missing("dealer_code", "invoice_date", "units_sold", "gross_amount", "discount_amount", "net_sales_amount", "currency") + [
        ("MISSING_VIN", F.col("vin").isNull()),
        ("ZERO_UNITS_SOLD", F.col("units_sold") == 0),
        ("INVALID_CURRENCY_FORMAT", F.col("currency").isNotNull() & ~F.col("currency").rlike(r"^[A-Z]{3}$")),
        ("UNSUPPORTED_CURRENCY_NO_FX_RATE", F.col("currency").isNotNull() & (F.col("currency") != reporting_currency.upper())),
        ("NEGATIVE_GROSS_ON_SALE", (F.col("units_sold") > 0) & (F.col("gross_amount") < 0)),
        ("POSITIVE_GROSS_ON_RETURN", (F.col("units_sold") < 0) & (F.col("gross_amount") > 0)),
        ("DISCOUNT_SIGN_MISMATCH", F.signum(F.col("discount_amount")) * F.signum(F.col("gross_amount")) < 0),
        ("DISCOUNT_EXCEEDS_GROSS", F.abs(F.col("discount_amount")) > F.abs(F.col("gross_amount"))),
        ("NET_AMOUNT_MISMATCH", F.abs(F.col("gross_amount") - F.col("discount_amount") - F.col("net_sales_amount")) > F.lit(0.005)),
    ]
    key_rules = (_missing("invoice_id", "line_no") + [
        ("INVALID_VIN_FORMAT", F.col("vin").isNotNull() & ~F.col("vin").rlike(VIN_RE)),
        ("INVALID_OPERATION", F.col("operation").isNotNull() & ~F.col("operation").isin("SNAPSHOT", *CDC_OPS)),
        ("MISSING_CHANGE_TIMESTAMP", F.col("operation").isin(*CDC_OPS) & F.col("change_timestamp").isNull()),
        ("INVALID_LINE_NO", F.col("line_no") < 1),
        ("NEGATIVE_CHANGE_SEQUENCE", F.col("change_sequence") < 0),
    ])
    return add_rules(df, key_rules + _only_for_changes(body))


def validate_quality(df: DataFrame) -> DataFrame:
    rules = _missing("inspection_id", "production_order_id", "defect_count", "inspection_outcome") + _vin_rules() + [
        ("NEGATIVE_DEFECT_COUNT", F.col("defect_count") < 0),
        ("NEGATIVE_REWORK_HOURS", F.col("rework_hours") < 0),
        ("INVALID_INSPECTION_OUTCOME", F.col("inspection_outcome").isNotNull() & ~F.col("inspection_outcome").isin("PASS", "FAIL", "REWORK")),
    ]
    return add_rules(df, rules)
