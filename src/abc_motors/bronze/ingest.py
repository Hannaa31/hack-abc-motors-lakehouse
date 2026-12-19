"""Bronze: land raw files as-is (all columns string) + metadata, with manifest.

* Never cleans or drops source data; malformed CSV rows are kept and flagged
  in ``_corrupt_record`` so Silver can quarantine them with a reason.
* Duplicate policy: the SAME file (source + sha256 + record_origin) re-delivered
  INTO THE SAME BATCH is skipped (idempotent rerun).  The same bytes arriving in
  a DIFFERENT batch are ingested again under that batch, so every batch is
  self-contained and Silver never depends on another batch's Bronze partition.
* Publication is "write new version, then commit": data is written to a unique
  ``pub=<token>`` folder that no reader can see; the committed index entry
  (``_manifest/index/batch_id=<id>/...json``) is the ONLY thing readers follow.
  A failed or forced re-ingest therefore never damages the previous valid data
  and works the same on a local disk and on S3 (no atomic rename needed).
* Error classes: bad file CONTENT -> status CORRUPT (data-quality);
  platform failures (S3, Spark, write ...) -> status FAILED, the stage raises
  ``BronzeOperationalError`` and the pipeline stops before Silver.
"""
from __future__ import annotations

import csv
import io
import json
import uuid
from dataclasses import dataclass, asdict

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from ..audit import AuditRecord, iso, utcnow, write_audit
from ..config import BATCH_ID_RE, Config
from ..contracts import META_COLS, RECORD_ORIGIN_SUPPLIED, RECORD_ORIGIN_SYNTHETIC, SOURCES, classify_file
from ..errors import BronzeOperationalError, SourceDataError
from ..logging_utils import get_logger
from ..storage import Storage

log = get_logger()

STATUS_SUCCESS, STATUS_SKIPPED_DUP = "SUCCESS", "SKIPPED_DUPLICATE"
STATUS_EMPTY, STATUS_CORRUPT, STATUS_UNMAPPED = "EMPTY", "CORRUPT", "UNMAPPED"
STATUS_FAILED = "FAILED"                      # infrastructure failure (not a data problem)
ERR_DATA, ERR_INFRA = "DATA_QUALITY", "INFRASTRUCTURE"
DATA_ERRORS = (SourceDataError, UnicodeDecodeError, csv.Error, json.JSONDecodeError)
OK_STATUSES = (STATUS_SUCCESS, STATUS_SKIPPED_DUP)


@dataclass
class FileManifestEntry:
    batch_id: str
    source_name: str | None
    source_file: str
    sha256: str | None
    size_bytes: int
    status: str
    rows_read: int = 0                     # rows read and written by THIS run
    rows_malformed: int = 0
    rows_skipped_duplicate: int | None = None   # rows of an identical, already-committed file (None = not applicable / unknown)
    record_origin: str | None = None
    error_class: str = ""                  # DATA_QUALITY | INFRASTRUCTURE | ""
    message: str = ""
    published_path: str | None = None
    ingested_at_utc: str | None = None


# ------------------------------------------------------------------ paths
def bronze_path(cfg: Config, source: str, batch_id: str) -> str:
    return cfg.layer_uri("bronze", source, f"ingest_batch_id={batch_id}")


def _index_dir(cfg: Config, batch_id: str) -> str:
    return cfg.layer_uri("bronze", "_manifest", "index", f"batch_id={batch_id}")


def _index_uri(cfg: Config, batch_id: str, source: str, sha: str, origin: str) -> str:
    return f"{_index_dir(cfg, batch_id)}/{source}__{sha}__{origin}.json"


def _entry_uri(cfg: Config, e: FileManifestEntry) -> str:
    return cfg.layer_uri("bronze", "_manifest", f"batch_id={e.batch_id}", f"{e.source_file}.json")


def manifest_entries(cfg: Config, batch_id: str) -> list[dict]:
    st = Storage()
    base = cfg.layer_uri("bronze", "_manifest", f"batch_id={batch_id}")
    return [json.loads(st.read_text(u)) for u, _ in st.list_files(base)]


# ------------------------------------------------------------------ CSV / JSON readers
def _csv_header(raw: bytes) -> list[str] | None:
    text = raw.decode("utf-8-sig", errors="strict")
    first = text.splitlines()[0] if text.strip() else ""
    if not first.strip():
        return None
    return next(csv.reader(io.StringIO(first)))


RESERVED_NAMES = {c.lower() for c in META_COLS} | {"_row_number"}


def validate_csv_header(header: list[str] | None) -> list[str]:
    """Reject headers that cannot be mapped 1:1 to Bronze columns.  Nothing is renamed or dropped."""
    if not header:
        raise SourceDataError("missing CSV header")
    if any(not h.strip() for h in header):
        raise SourceDataError(f"blank column name in CSV header (position {[i + 1 for i, h in enumerate(header) if not h.strip()]})")
    seen: dict[str, str] = {}
    for h in header:
        key = h.strip().lower()
        if key in seen:
            kind = "duplicate" if seen[key] == h else "colliding after trim/case normalisation"
            raise SourceDataError(f"{kind} CSV header names: {seen[key]!r} and {h!r}")
        seen[key] = h
        if key in RESERVED_NAMES:
            raise SourceDataError(f"CSV header {h!r} collides with a reserved pipeline metadata column")
    return header


def read_raw_csv(spark: SparkSession, uri: str, header: list[str]) -> DataFrame:
    schema = StructType([StructField(c, StringType(), True) for c in header]
                        + [StructField("_corrupt_record", StringType(), True)])
    return (spark.read.schema(schema).option("header", True).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record").option("multiLine", False)
            .option("ignoreLeadingWhiteSpace", False).option("ignoreTrailingWhiteSpace", False)
            .option("quote", '"').option("escape", '"').csv(uri))


def detect_json_layout(head: bytes, override: str | None = None) -> str:
    """'array' | 'jsonl' | 'object' (pretty-printed).  Looks only at the first 64 KB - the file is never loaded
    into driver memory.  Override with cfg.extra['json_format'] when the producer's format is known."""
    if override in ("array", "jsonl", "object"):
        return override
    s = head.lstrip(b"\xef\xbb\xbf \t\r\n")
    if s.startswith(b"["):
        return "array"
    first = s.split(b"\n", 1)[0].strip()
    try:
        json.loads(first.decode("utf-8"))
        return "jsonl"                      # first line is a complete JSON value -> one value per line
    except (ValueError, UnicodeDecodeError):
        return "object"                     # value spans several lines (pretty printed) or is invalid


def read_raw_json(spark: SparkSession, uri: str, layout: str) -> DataFrame:
    """JSON array / JSON Lines / pretty-printed object; every primitive is kept as its original text."""
    rdr = (spark.read.option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
           .option("primitivesAsString", True))
    df = rdr.option("multiLine", layout != "jsonl").json(uri)
    cols = []
    for f in df.schema.fields:
        if f.name == "_corrupt_record":
            continue
        t = f.dataType.simpleString()
        cols.append((F.to_json(F.col(f"`{f.name}`")) if t.startswith(("struct", "array", "map")) else F.col(f"`{f.name}`").cast("string")).alias(f.name))
    corrupt = F.col("_corrupt_record") if "_corrupt_record" in df.columns else F.lit(None).cast("string")
    return df.select(*cols, corrupt.alias("_corrupt_record"))


def _add_row_ids(df: DataFrame) -> DataFrame:
    """Per-file ingestion ordinal WITHOUT a global single-partition window.

    partition offset (tiny table) + position inside the partition.  The ordinal is the row's position in file
    order (== the CSV data-row number, header excluded, for files without embedded line breaks); it is unique
    within a file and is an INGESTION ordinal, not a guaranteed physical line number.
    """
    mask = (1 << 33) - 1
    b = df.withColumn("_pid", F.spark_partition_id()).withColumn("_pos", F.monotonically_increasing_id().bitwiseAND(F.lit(mask))).cache()
    w = Window.orderBy("_pid").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    offs = b.groupBy("_pid").count().withColumn("_off", F.sum("count").over(w) - F.col("count")).select("_pid", "_off")
    return (b.join(F.broadcast(offs), "_pid").withColumn("_row_number", (F.col("_off") + F.col("_pos") + 1).cast("long"))
            .drop("_pid", "_pos", "_off"))


def _add_meta(df: DataFrame, e: FileManifestEntry, origin: str, ts: str) -> DataFrame:
    return (_add_row_ids(df)
            .withColumn("_batch_id", F.lit(e.batch_id)).withColumn("_source_name", F.lit(e.source_name))
            .withColumn("_source_file", F.lit(e.source_file)).withColumn("_source_file_sha256", F.lit(e.sha256))
            .withColumn("_ingested_at_utc", F.lit(ts)).withColumn("_record_origin", F.lit(origin)))


# ------------------------------------------------------------------ publish / commit
def _write_version(df: DataFrame, target: str) -> None:
    """Write one NEW, uniquely named version folder (never an existing one)."""
    df.write.mode("errorifexists").parquet(target)


def _find_index(cfg: Config, st: Storage, batch_id: str, src: str, sha: str, origin: str) -> dict | None:
    uri = _index_uri(cfg, batch_id, src, sha, origin)
    return json.loads(st.read_text(uri)) if st.exists(uri) else None


def committed_bronze_paths(cfg: Config, source: str, batch_id: str | None = None, upto_batch: str | None = None) -> list[str]:
    """Published (committed) Bronze folders of ``source``: one batch, or every batch <= ``upto_batch``."""
    st = Storage()
    if batch_id:
        dirs = [_index_dir(cfg, batch_id)]
    else:
        root = cfg.layer_uri("bronze", "_manifest", "index")
        dirs = [d for d in st.list_dirs(root) if upto_batch is None or d.rstrip("/").rsplit("batch_id=", 1)[-1] <= upto_batch]
    paths: list[str] = []
    for d in dirs:
        for uri, _ in st.list_files(d):
            if uri.rsplit("/", 1)[-1].startswith(f"{source}__"):
                paths.append(json.loads(st.read_text(uri))["published_path"])
    return sorted(set(paths))


def read_committed(spark: SparkSession, paths: list[str]) -> DataFrame | None:
    return spark.read.option("mergeSchema", "true").parquet(*paths) if paths else None


def read_bronze(spark: SparkSession, cfg: Config, source: str, batch_id: str) -> DataFrame | None:
    """Committed Bronze rows of one source for one batch (None if nothing was landed).
    Incomplete or superseded version folders are never read: only the committed index is followed."""
    return read_committed(spark, committed_bronze_paths(cfg, source, batch_id=batch_id))


def _ingest_file(spark: SparkSession, cfg: Config, st: Storage, uri: str, src: str, e: FileManifestEntry,
                 origin: str, previous: dict | None) -> None:
    spec = SOURCES[src]
    head = st.read_bytes(uri, 65536)
    try:
        if spec["format"] == "csv":
            df = read_raw_csv(spark, uri, validate_csv_header(_csv_header(head)))
        else:
            if head.strip() in (b"[]", b""):
                e.status, e.message = STATUS_EMPTY, "JSON file holds no records"
                return
            df = read_raw_json(spark, uri, detect_json_layout(head, cfg.extra.get("json_format")))
            if not [c for c in df.columns if c != "_corrupt_record"]:
                raise SourceDataError("JSON could not be parsed into records")
        out = _add_meta(df, e, origin, iso(utcnow())).cache()
        rows = out.count()
        malformed = out.filter(F.col("_corrupt_record").isNotNull()).count()
        if spec["format"] == "json" and rows and malformed == rows:
            raise SourceDataError("JSON could not be parsed into records (every record is malformed)")
    except AnalysisException as ex:          # Spark could not make sense of the file content
        raise SourceDataError(f"unreadable source content: {str(ex).splitlines()[0][:200]}") from ex
    try:
        if rows == 0:
            e.status, e.message = STATUS_EMPTY, "header only, no data rows"
            return
        target = f"{bronze_path(cfg, src, e.batch_id)}/file_sha={e.sha256[:12]}/pub={uuid.uuid4().hex[:12]}"
        try:
            _write_version(out, target)
            if not st.exists(f"{target}/_SUCCESS"):
                raise BronzeOperationalError(f"write of {target} did not complete (no _SUCCESS marker)")
            if spark.read.parquet(target).count() != rows:
                raise BronzeOperationalError(f"read-back row count of {target} differs from the {rows} rows written")
        except Exception as ex:  # noqa: BLE001 - the invisible, uncommitted version is removed; the old one stays untouched
            try:
                st.delete_prefix(target)
            except Exception:  # noqa: BLE001
                log.warning("bronze: could not clean up uncommitted version %s", target)
            raise BronzeOperationalError(f"{type(ex).__name__}: {str(ex)[:300]}") from ex
        e.rows_read, e.rows_malformed, e.published_path = rows, malformed, target
        # COMMIT: the index entry is what readers follow; written last, only after verified publication
        st.write_text(_index_uri(cfg, e.batch_id, src, e.sha256, origin), json.dumps(
            {"batch_id": e.batch_id, "source": src, "file": e.source_file, "sha256": e.sha256, "record_origin": origin,
             "rows_read": rows, "rows_malformed": malformed, "published_path": target, "committed_at_utc": iso(utcnow())}))
        if previous and previous.get("published_path") and previous["published_path"] != target:
            try:
                st.delete_prefix(previous["published_path"])        # superseded version (forced re-ingest), best effort
            except Exception:  # noqa: BLE001
                log.warning("bronze: could not remove superseded version %s", previous["published_path"])
    finally:
        out.unpersist()


# ------------------------------------------------------------------ batch ingestion
def _flush_audits(cfg: Config, st: Storage, per_source: dict[str, AuditRecord], started, failed: str | None = None) -> None:
    for a in per_source.values():
        files = a.extra.get("files", [])
        statuses = {f["status"] for f in files}
        a.extra["files_skipped_duplicate"] = sum(1 for f in files if f["status"] == STATUS_SKIPPED_DUP)
        if STATUS_FAILED in statuses or failed:
            a.extra["error_class"] = ERR_INFRA
            a.finish("FAILED", failed or "; ".join(sorted(statuses)))
        else:
            if statuses - set(OK_STATUSES):
                a.extra["error_class"] = ERR_DATA
            a.finish("SUCCESS" if statuses <= set(OK_STATUSES) else "COMPLETED_WITH_WARNINGS", "; ".join(sorted(statuses)))
        write_audit(cfg, st, a)


def ingest_batch(spark: SparkSession, cfg: Config, batch_id: str, force: bool = False,
                 origin: str = RECORD_ORIGIN_SUPPLIED) -> list[FileManifestEntry]:
    """Ingest every file of ``<landing>/<batch_id>/`` into Bronze.

    Accepts partial batches (focused tests, ad-hoc loads); the strict whole-batch contract is checked separately
    by ``bronze.completeness.check_batch_completeness``.  Raises ``BronzeOperationalError`` on platform failures.
    """
    if not BATCH_ID_RE.match(batch_id):
        raise ValueError(f"bad batch id {batch_id!r}; expected batch_YYYYMMDD_sequence")
    st = Storage()
    folder = cfg.layer_uri("landing", batch_id)
    files = st.list_files(folder)
    if not files:
        raise FileNotFoundError(f"no files found in {folder}")
    started = utcnow()
    entries: list[FileManifestEntry] = []
    per_source: dict[str, AuditRecord] = {}
    for uri, size in files:
        name = uri.rstrip("/").split("/")[-1]
        if name.startswith(("_", ".")) or name.lower().endswith(".txt"):
            continue
        src = classify_file(name)
        e = FileManifestEntry(batch_id, src, name, None, size, STATUS_SUCCESS, record_origin=origin)
        operational: Exception | None = None
        try:
            if src is None:
                e.status, e.message = STATUS_UNMAPPED, "file name does not match any registered source"
            elif size == 0:
                e.sha256, e.status, e.message = st.sha256(uri), STATUS_EMPTY, "zero-byte file"
            else:
                e.sha256 = st.sha256(uri)
                other = RECORD_ORIGIN_SYNTHETIC if origin == RECORD_ORIGIN_SUPPLIED else RECORD_ORIGIN_SUPPLIED
                prev = _find_index(cfg, st, batch_id, src, e.sha256, origin)
                if origin == RECORD_ORIGIN_SYNTHETIC and not cfg.include_synthetic:
                    e.status, e.message = STATUS_UNMAPPED, "synthetic data disabled (include_synthetic=false)"
                elif _find_index(cfg, st, batch_id, src, e.sha256, other):
                    raise SourceDataError(f"identical file already ingested in this batch as record_origin={other}; "
                                          f"refusing to relabel it {origin}")
                elif prev and not force:
                    e.status, e.message = STATUS_SKIPPED_DUP, "identical file already ingested in this batch"
                    e.rows_skipped_duplicate = prev.get("rows_read")        # None when the index predates row counts
                else:
                    _ingest_file(spark, cfg, st, uri, src, e, origin, prev)
        except DATA_ERRORS as exc:
            e.status, e.error_class, e.message = STATUS_CORRUPT, ERR_DATA, f"{type(exc).__name__}: {str(exc)[:300]}"
            log.error("bronze: %s data error: %s", name, e.message)
        except Exception as exc:  # noqa: BLE001 - infrastructure: recorded, then the stage FAILS (never "CORRUPT")
            e.status, e.error_class, e.message = STATUS_FAILED, ERR_INFRA, f"{type(exc).__name__}: {str(exc)[:300]}"
            operational = exc
            log.error("bronze: %s operational failure: %s", name, e.message)
        e.ingested_at_utc = iso(utcnow())
        st.write_text(_entry_uri(cfg, e), json.dumps(asdict(e)))
        entries.append(e)
        log.info("bronze: %s -> %s (%d rows, %d malformed) %s", name, e.status, e.rows_read, e.rows_malformed, e.message)
        a = per_source.setdefault(src or "unmapped", AuditRecord(batch_id, "bronze", src or "unmapped", started_at_utc=iso(started)))
        known_skip = e.rows_skipped_duplicate or 0
        a.records_read += e.rows_read + known_skip                  # rows examined = rows written now + rows of skipped identical files
        a.records_inserted += e.rows_read if e.status == STATUS_SUCCESS else 0
        a.records_rejected += e.rows_malformed                      # malformed rows are KEPT in Bronze and flagged for Silver quarantine
        a.records_valid += (e.rows_read - e.rows_malformed) if e.status == STATUS_SUCCESS else 0
        a.records_duplicated += known_skip                          # FILE-level duplicate rows (row-level duplicates are Silver's job)
        a.extra.setdefault("files", []).append({"file": e.source_file, "status": e.status, "error_class": e.error_class,
                                                "rows_written": e.rows_read, "rows_skipped_duplicate": e.rows_skipped_duplicate})
        if operational is not None:
            _flush_audits(cfg, st, per_source, started, failed=f"{name}: {e.message}")
            raise BronzeOperationalError(f"bronze stage failed on {name}: {e.message}") from operational
    _flush_audits(cfg, st, per_source, started)
    bad = [e for e in entries if e.status in (STATUS_CORRUPT, STATUS_EMPTY, STATUS_UNMAPPED)]
    if bad:
        log.warning("bronze batch %s: %d file(s) not ingested: %s", batch_id, len(bad), [(b.source_file, b.status) for b in bad])
    return entries
