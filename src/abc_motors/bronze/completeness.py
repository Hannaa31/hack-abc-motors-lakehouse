"""Whole-batch completeness check (separate from single-file ingestion so focused tests can ingest one file).

The required sources come from ``contracts.BATCH_CONTRACT`` (overridable through ``cfg.extra['batch_contract']``,
``cfg.extra['batch_profile']`` / ``['batch_profiles']`` = {batch_id: profile}).  Optional sources are only reported.
"""
from __future__ import annotations

import json

from ..audit import AuditRecord, write_audit
from ..config import Config
from ..contracts import BATCH_CONTRACT
from ..errors import BatchIncompleteError
from ..storage import Storage
from .ingest import OK_STATUSES, manifest_entries


def contract(cfg: Config) -> dict:
    return cfg.extra.get("batch_contract") or BATCH_CONTRACT


def resolve_profile(cfg: Config, batch_id: str, present: set[str], explicit: str | None = None) -> str:
    c = contract(cfg)
    prof = explicit or (cfg.extra.get("batch_profiles") or {}).get(batch_id) or cfg.extra.get("batch_profile")
    if not prof:
        prof = "baseline" if present & set(c["infer_baseline_if_any"]) else "incremental"
    if prof not in c["profiles"]:
        raise ValueError(f"unknown batch profile {prof!r}; known: {sorted(c['profiles'])}")
    return prof


def check_batch_completeness(cfg: Config, batch_id: str, profile: str | None = None, raise_on_incomplete: bool = True) -> dict:
    """Evaluate the committed Bronze manifest of ``batch_id`` against the batch contract and write an audit record."""
    c = contract(cfg)
    entries = manifest_entries(cfg, batch_id)
    state = {}
    for e in entries:
        if e.get("source_name"):
            # a source is satisfied by ANY healthy file; otherwise remember the worst status for the message
            if e["status"] in OK_STATUSES:
                state[e["source_name"]] = e["status"]
            else:
                state.setdefault(e["source_name"], e["status"])
    ok = {s for s, st_ in state.items() if st_ in OK_STATUSES}
    prof = resolve_profile(cfg, batch_id, set(state), profile)
    required = c["profiles"][prof]["required"]
    problems = {s: ("ABSENT" if s not in state else state[s]) for s in required if s not in ok}
    report = {"batch_id": batch_id, "profile": prof, "required": required, "problems": problems,
              "optional_absent": [s for s in c["optional"] if s not in state],
              "present": sorted(ok), "complete": not problems}
    a = AuditRecord(batch_id, "bronze", "batch_completeness", extra=report)
    a.finish("SUCCESS" if not problems else "FAILED_INCOMPLETE_BATCH",
             "complete" if not problems else f"required sources missing/failed: {problems}")
    write_audit(cfg, Storage(), a)
    if problems and raise_on_incomplete:
        raise BatchIncompleteError(f"batch {batch_id} ({prof}) is incomplete: {json.dumps(problems)}")
    return report
