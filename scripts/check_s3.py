"""Smoke test of the AWS setup: boto3 write/read/list and a Spark s3a round trip.

    python scripts/check_s3.py            # uses .env values exported in your shell

Writes only under _manifests/_smoke_test/ and bronze/_smoke_test/ (allowed by the
IAM policy) and removes the bronze test folder again.
"""

import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from drug_safety.common import settings  # noqa: E402
from drug_safety.storage.lake import get_lake  # noqa: E402


def main() -> None:
    lake = get_lake()
    print(f"lake: {lake.root} (region {settings.AWS_REGION})")
    token = uuid.uuid4().hex[:8]
    key = f"_manifests/_smoke_test/{token}.json"
    lake.write_json(key, {"ok": True})
    assert lake.read_json(key) == {"ok": True}
    print(f"boto3 write/read OK: {lake.uri(key)}")
    print(f"list OK: {len(lake.list_keys('_manifests/'))} objects under _manifests/")

    from drug_safety.spark.session import build_spark

    spark = build_spark("s3-smoke-test", lake_root=lake.root)
    path = lake.spark_path(f"bronze/_smoke_test/{token}")
    spark.range(10).write.mode("overwrite").parquet(path)
    assert spark.read.parquet(path).count() == 10
    print(f"spark s3a write/read OK: {path}")
    lake.delete_prefix(f"bronze/_smoke_test/{token}")
    spark.stop()
    print("All good: AWS credentials, bucket policy and s3a jars work.")


if __name__ == "__main__":
    main()
