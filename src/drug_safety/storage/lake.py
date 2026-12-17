"""Small storage layer for the data lake.

Two backends with the same functions:
- S3, when the lake root is ``s3://<bucket>`` (boto3 for Python, ``s3a://`` for Spark)
- a local folder, when the lake root is a path (tests, dry runs without AWS)

Keys are always relative to the lake root, e.g. ``landing/drug_events/...``.
"""

from __future__ import annotations

import json
import os
import shutil
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from drug_safety.common import settings


@dataclass(frozen=True)
class Lake:
    root: str  # "s3://bucket" or an absolute local path

    @property
    def is_s3(self) -> bool:
        return self.root.startswith("s3://") or self.root.startswith("s3a://")

    @property
    def bucket(self) -> str:
        return self.root.split("://", 1)[1].split("/", 1)[0]

    @property
    def base_prefix(self) -> str:
        """Optional prefix inside the bucket (s3://bucket/some/prefix)."""
        rest = self.root.split("://", 1)[1]
        return rest.split("/", 1)[1].strip("/") if "/" in rest else ""

    # -------------------------------------------------------------- paths
    def _s3_key(self, key: str) -> str:
        key = key.lstrip("/")
        return f"{self.base_prefix}/{key}" if self.base_prefix else key

    def _local(self, key: str) -> Path:
        return Path(self.root) / key.lstrip("/")

    def spark_path(self, key: str) -> str:
        """Path Spark should read or write (s3a:// for S3)."""
        if self.is_s3:
            return f"s3a://{self.bucket}/{self._s3_key(key)}"
        return str(self._local(key))

    def uri(self, key: str) -> str:
        if self.is_s3:
            return f"s3://{self.bucket}/{self._s3_key(key)}"
        return str(self._local(key))

    # ----------------------------------------------------------- objects
    def exists(self, key: str) -> bool:
        return self.size(key) is not None

    def size(self, key: str) -> int | None:
        if self.is_s3:
            from botocore.exceptions import ClientError

            try:
                head = _s3_client().head_object(Bucket=self.bucket, Key=self._s3_key(key))
                return int(head["ContentLength"])
            except ClientError as err:
                if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                    return None
                raise
        path = self._local(key)
        return path.stat().st_size if path.is_file() else None

    def upload_file(self, local_path: str | Path, key: str) -> None:
        if self.is_s3:
            _s3_client().upload_file(str(local_path), self.bucket, self._s3_key(key))
            return
        dest = self._local(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path, dest)

    def read_text(self, key: str) -> str | None:
        if self.is_s3:
            from botocore.exceptions import ClientError

            try:
                obj = _s3_client().get_object(Bucket=self.bucket, Key=self._s3_key(key))
            except ClientError as err:
                if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                    return None
                raise
            return obj["Body"].read().decode("utf-8")
        path = self._local(key)
        return path.read_text(encoding="utf-8") if path.is_file() else None

    def write_text(self, key: str, text: str) -> None:
        """Write a small text object. On S3 a PUT is atomic: readers see the old
        or the new object, never half of one. Locally we write then rename."""
        if self.is_s3:
            _s3_client().put_object(
                Bucket=self.bucket,
                Key=self._s3_key(key),
                Body=text.encode("utf-8"),
                ContentType="application/json",
            )
            return
        dest = self._local(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, dest)

    def read_json(self, key: str) -> dict | None:
        text = self.read_text(key)
        return json.loads(text) if text is not None else None

    def write_json(self, key: str, data: dict) -> None:
        self.write_text(key, json.dumps(data, indent=2, sort_keys=False) + "\n")

    def append_line(self, key: str, line: str) -> None:
        """Append one line (S3 has no append: read, add, write)."""
        current = self.read_text(key) or ""
        if current and not current.endswith("\n"):
            current += "\n"
        self.write_text(key, current + line.rstrip("\n") + "\n")

    def list_keys(self, prefix: str) -> list[str]:
        """All object keys under a prefix (relative to the lake root)."""
        if self.is_s3:
            paginator = _s3_client().get_paginator("list_objects_v2")
            full_prefix = self._s3_key(prefix)
            keys: list[str] = []
            for page in paginator.paginate(Bucket=self.bucket, Prefix=full_prefix):
                for obj in page.get("Contents", []):
                    k = obj["Key"]
                    keys.append(k[len(self.base_prefix) + 1 :] if self.base_prefix else k)
            return sorted(keys)
        base = self._local(prefix)
        if not base.exists():
            return []
        root = Path(self.root)
        return sorted(str(p.relative_to(root)) for p in base.rglob("*") if p.is_file())

    def list_dirs(self, prefix: str) -> list[str]:
        """Direct child 'folders' of a prefix (names only)."""
        prefix = prefix.rstrip("/") + "/"
        if self.is_s3:
            paginator = _s3_client().get_paginator("list_objects_v2")
            names: set[str] = set()
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self._s3_key(prefix), Delimiter="/"):
                for cp in page.get("CommonPrefixes", []):
                    names.add(cp["Prefix"].rstrip("/").rsplit("/", 1)[-1])
            return sorted(names)
        base = self._local(prefix)
        return sorted(p.name for p in base.iterdir() if p.is_dir()) if base.exists() else []

    def delete_prefix(self, prefix: str) -> int:
        """Delete everything under a prefix. Refuses anything under landing/."""
        if prefix.lstrip("/").startswith("landing"):
            raise PermissionError("landing/ is write-once: deleting it is not allowed")
        if self.is_s3:
            keys = self.list_keys(prefix)
            client = _s3_client()
            for i in range(0, len(keys), 1000):
                batch = [{"Key": self._s3_key(k)} for k in keys[i : i + 1000]]
                client.delete_objects(Bucket=self.bucket, Delete={"Objects": batch})
            return len(keys)
        path = self._local(prefix)
        if not path.exists():
            return 0
        count = sum(1 for p in path.rglob("*") if p.is_file())
        shutil.rmtree(path)
        return count


@lru_cache(maxsize=1)
def _s3_client():
    import boto3

    kwargs = {"region_name": settings.AWS_REGION}
    if settings.S3_ENDPOINT_URL:
        kwargs["endpoint_url"] = settings.S3_ENDPOINT_URL
    return boto3.client("s3", **kwargs)


def get_lake(root: str | None = None) -> Lake:
    root = root or settings.lake_uri()
    if not (root.startswith("s3://") or root.startswith("s3a://")):
        root = str(Path(root).resolve())
    return Lake(root=root)
