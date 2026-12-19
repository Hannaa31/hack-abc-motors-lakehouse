"""Audit records (one small JSON line-file per batch/layer/source, UTC)."""
from __future__ import annotations

import json
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone

from .config import Config
from .storage import Storage


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime | None) -> str | None:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if dt else None


@dataclass
class AuditRecord:
    batch_id: str
    layer: str                     # bronze | silver | gold
    source_name: str               # source or gold table
    records_read: int = 0
    records_valid: int = 0
    records_rejected: int = 0
    records_inserted: int = 0
    records_updated: int = 0
    records_deleted: int = 0
    records_duplicated: int = 0
    records_unchanged: int = 0
    records_stale: int = 0
    processing_status: str = "STARTED"
    started_at_utc: str = field(default_factory=lambda: iso(utcnow()))
    completed_at_utc: str | None = None
    message: str = ""
    extra: dict = field(default_factory=dict)

    def finish(self, status: str = "SUCCESS", message: str = "") -> "AuditRecord":
        self.processing_status, self.message = status, message
        self.completed_at_utc = iso(utcnow())
        return self


def write_audit(cfg: Config, st: Storage, rec: AuditRecord) -> str:
    uri = cfg.layer_uri("audit", "pipeline_audit", f"batch_id={rec.batch_id}", f"{rec.layer}__{rec.source_name}.json")
    st.write_text(uri, json.dumps(asdict(rec), default=str))
    return uri


def read_audit(cfg: Config, st: Storage, batch_id: str) -> list[dict]:
    base = cfg.layer_uri("audit", "pipeline_audit", f"batch_id={batch_id}")
    return [json.loads(st.read_text(u)) for u, _ in st.list_files(base)]
