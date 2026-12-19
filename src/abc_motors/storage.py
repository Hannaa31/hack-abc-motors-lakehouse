"""Tiny file-storage abstraction for the non-Spark work (manifests, hashing,
audit JSON).  Local paths use the filesystem; ``s3://`` uses boto3 (imported
lazily, so local development never needs AWS libraries or credentials)."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Iterator


MISSING_CODES = {"404", "NoSuchKey", "NotFound"}


def _split_s3(uri: str) -> tuple[str, str]:
    b, _, k = uri[5:].partition("/")
    return b, k


class Storage:
    def __init__(self) -> None:
        self._s3 = None

    @property
    def s3(self):
        if self._s3 is None:
            import boto3  # noqa: WPS433 (lazy on purpose)
            self._s3 = boto3.client("s3")
        return self._s3

    # ---- helpers
    @staticmethod
    def is_s3(uri: str) -> bool:
        return uri.startswith("s3://")

    def list_files(self, uri: str) -> list[tuple[str, int]]:
        """Files directly under ``uri`` (non-recursive) as (uri, size)."""
        out: list[tuple[str, int]] = []
        if self.is_s3(uri):
            b, k = _split_s3(uri.rstrip("/") + "/")
            pag = self.s3.get_paginator("list_objects_v2")
            for page in pag.paginate(Bucket=b, Prefix=k, Delimiter="/"):
                for o in page.get("Contents", []):
                    if not o["Key"].endswith("/"):
                        out.append((f"s3://{b}/{o['Key']}", o["Size"]))
        else:
            p = Path(uri)
            if p.is_dir():
                out = [(str(f), f.stat().st_size) for f in sorted(p.iterdir()) if f.is_file()]
        return sorted(out)

    def list_dirs(self, uri: str) -> list[str]:
        if self.is_s3(uri):
            b, k = _split_s3(uri.rstrip("/") + "/")
            out: list[str] = []
            for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=k, Delimiter="/"):
                out += [f"s3://{b}/{c['Prefix'].rstrip('/')}" for c in page.get("CommonPrefixes", [])]
            return sorted(out)
        p = Path(uri)
        return sorted(str(d) for d in p.iterdir() if d.is_dir()) if p.is_dir() else []

    def exists(self, uri: str) -> bool:
        if self.is_s3(uri):
            b, k = _split_s3(uri)
            try:
                self.s3.head_object(Bucket=b, Key=k)
                return True
            except Exception as e:  # noqa: BLE001
                resp = getattr(e, "response", None) or {}
                code = str(resp.get("Error", {}).get("Code", ""))
                status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
                if code in MISSING_CODES or status == 404:      # confirmed "does not exist"
                    return False
                raise                                           # AccessDenied, throttling, network ... must not look like "missing"
        return Path(uri).exists()

    def read_bytes(self, uri: str, limit: int | None = None) -> bytes:
        if self.is_s3(uri):
            b, k = _split_s3(uri)
            kw = {"Range": f"bytes=0-{limit - 1}"} if limit else {}
            return self.s3.get_object(Bucket=b, Key=k, **kw)["Body"].read()
        with open(uri, "rb") as fh:
            return fh.read(limit) if limit else fh.read()

    def read_text(self, uri: str) -> str:
        return self.read_bytes(uri).decode("utf-8")

    def write_text(self, uri: str, text: str) -> None:
        if self.is_s3(uri):
            b, k = _split_s3(uri)
            self.s3.put_object(Bucket=b, Key=k, Body=text.encode("utf-8"))
        else:
            Path(uri).parent.mkdir(parents=True, exist_ok=True)
            Path(uri).write_text(text, encoding="utf-8")

    def sha256(self, uri: str) -> str:
        h = hashlib.sha256()
        if self.is_s3(uri):
            b, k = _split_s3(uri)
            body = self.s3.get_object(Bucket=b, Key=k)["Body"]
            for chunk in iter(lambda: body.read(1024 * 1024), b""):
                h.update(chunk)
        else:
            with open(uri, "rb") as fh:
                for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                    h.update(chunk)
        return h.hexdigest()

    def delete_prefix(self, uri: str) -> None:
        if self.is_s3(uri):
            b, k = _split_s3(uri.rstrip("/") + "/")
            pag = self.s3.get_paginator("list_objects_v2")
            for page in pag.paginate(Bucket=b, Prefix=k):
                objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
                if objs:
                    self.s3.delete_objects(Bucket=b, Delete={"Objects": objs})
        else:
            import shutil
            if os.path.isdir(uri):
                shutil.rmtree(uri)
