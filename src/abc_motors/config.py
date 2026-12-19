"""Configuration handling (JSON file + ``ABC_*`` environment overrides).

Nothing in here is hardcoded to a laptop or an AWS account: roots are URIs
(``/some/dir`` locally, ``s3://<bucket>/hack/automotive`` in AWS).
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field, asdict
from pathlib import Path

BATCH_ID_RE = re.compile(r"^batch_\d{8}_\d{3}$")
S3_ROOT_PREFIX = "hack/automotive"  # every S3 object must live under this prefix

_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Return (bucket, key) of a strict ``s3://bucket/key`` URI; the key has no leading/trailing slash.

    Rejects what could escape the permitted namespace: empty bucket, empty / '.' / '..' path segments
    (so no ``..`` traversal and no ``//``), backslashes, whitespace, control characters, query or fragment parts.
    """
    if not isinstance(uri, str) or not uri.startswith("s3://"):
        raise ValueError(f"not an s3:// URI: {uri!r}")
    rest = uri[5:]
    if any(ch in rest for ch in ("\\", "?", "#")) or any(ord(ch) < 33 for ch in rest):
        raise ValueError(f"S3 URI contains illegal characters: {uri!r}")
    bucket, _, key = rest.partition("/")
    if not bucket or not _BUCKET_RE.match(bucket):
        raise ValueError(f"S3 URI has an empty or malformed bucket name: {uri!r}")
    key = key[:-1] if key.endswith("/") else key        # one trailing slash is harmless
    segments = key.split("/") if key else []
    if any(s in ("", ".", "..") for s in segments):
        raise ValueError(f"S3 path must not contain empty, '.' or '..' segments: {uri!r}")
    return bucket, key


def _inside_prefix(key: str) -> bool:
    """Exact path-segment boundary: hack/automotive or hack/automotive/<child> (never hack/automotiveevil)."""
    return key == S3_ROOT_PREFIX or key.startswith(S3_ROOT_PREFIX + "/")


def normalize_s3_uri(uri: str) -> str:
    bucket, key = parse_s3_uri(uri)
    return f"s3://{bucket}/{key}" if key else f"s3://{bucket}"


LAYER_DIRS = {
    "landing": "landing",
    "bronze": "bronze",
    "silver": "silver",
    "gold": "gold",
    "quarantine": "quarantine",
    "audit": "audit",
}


@dataclass
class Config:
    mode: str = "local"                       # local | aws
    root_uri: str = ""                        # data root (layers live below it)
    landing_uri: str = ""                     # where batch folders are picked up
    table_format: str = "parquet"             # parquet (local) | iceberg (aws)
    catalog_name: str = "glue_catalog"        # Iceberg catalog alias in Spark
    db_bronze: str = "hack_abc_motors_bronze"
    db_silver: str = "hack_abc_motors_silver"
    db_gold: str = "hack_abc_motors_gold"
    reporting_currency: str = "INR"
    include_synthetic: bool = False           # allow record_origin=SYNTHETIC files
    spark_shuffle_partitions: int = 4
    extra: dict = field(default_factory=dict)

    # ---- paths -------------------------------------------------------------
    def layer_uri(self, layer: str, *parts: str) -> str:
        base = self.landing_uri if layer == "landing" and self.landing_uri else f"{self.root_uri.rstrip('/')}/{LAYER_DIRS[layer]}"
        return "/".join([base.rstrip("/"), *[p.strip("/") for p in parts]])

    def table_uri(self, layer: str, table: str) -> str:
        return self.layer_uri(layer, table)

    def database(self, layer: str) -> str:
        return {"bronze": self.db_bronze, "silver": self.db_silver, "gold": self.db_gold}[layer]

    def table_ident(self, layer: str, table: str) -> str:
        return f"{self.catalog_name}.{self.database(layer)}.{table}"

    def validate(self) -> None:
        if self.mode not in ("local", "aws"):
            raise ValueError("mode must be local or aws")
        if self.table_format not in ("parquet", "iceberg"):
            raise ValueError("table_format must be parquet or iceberg")
        if self.mode == "aws":
            if not self.root_uri.startswith("s3://"):
                raise ValueError("aws mode needs root_uri like s3://<bucket>/hack/automotive")
            bucket, key = parse_s3_uri(self.root_uri)
            if not _inside_prefix(key):
                raise ValueError(f"S3 root must live under the '{S3_ROOT_PREFIX}' prefix (IAM restriction)")
            self.root_uri = normalize_s3_uri(self.root_uri)
            if self.landing_uri:             # landing must use the SAME confirmed bucket and stay inside the namespace
                lb, lk = parse_s3_uri(self.landing_uri)
                if lb != bucket or not _inside_prefix(lk):
                    raise ValueError(f"landing_uri must be in bucket '{bucket}' under '{S3_ROOT_PREFIX}/' (IAM restriction)")
                self.landing_uri = normalize_s3_uri(self.landing_uri)
            if self.table_format != "iceberg":
                raise ValueError("aws mode uses iceberg tables")
        if not self.root_uri:
            raise ValueError("root_uri is required")

    def to_dict(self) -> dict:
        return asdict(self)


def repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_config(path: str | None = None, **overrides) -> Config:
    """Load config JSON; env vars ``ABC_<FIELD>`` and kwargs override it."""
    data: dict = {}
    if path:
        data = json.loads(Path(path).read_text())
    cfg = Config(**{k: v for k, v in data.items() if k in Config.__dataclass_fields__})
    if not cfg.root_uri and cfg.mode == "local":
        cfg.root_uri = str(repo_root())
    for name in Config.__dataclass_fields__:
        env = os.environ.get(f"ABC_{name.upper()}")
        if env is not None:
            cur = getattr(cfg, name)
            setattr(cfg, name, type(cur)(env) if not isinstance(cur, (bool, dict)) else env.lower() in ("1", "true", "yes"))
    for k, v in overrides.items():
        if v is not None:
            setattr(cfg, k, v)
    if cfg.mode == "local" and not cfg.landing_uri:
        cfg.landing_uri = str(repo_root() / "sample_data" / "batches")
    cfg.validate()
    return cfg
