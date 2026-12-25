"""Check for committed Bronze Parquet objects before starting a batch."""

import os
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError, ConnectTimeoutError


def bronze_ready() -> bool:
    path = urlsplit(os.getenv("BANKSTREAM_BRONZE_PATH", "s3a://bankstream/bronze/transactions-v2/"))
    if path.scheme not in {"s3", "s3a"} or not path.netloc:
        raise ValueError("Bronze path must be an s3 or s3a URI")
    mode = os.getenv("S3_AUTH_MODE", "minio").lower()
    options = {}
    if mode in {"minio", "floci"}:
        options = {
            "endpoint_url": os.getenv("S3_ENDPOINT") or (
                "http://minio:9000" if mode == "minio" else "http://host.docker.internal:4566"
            ),
            "aws_access_key_id": os.getenv("MINIO_ROOT_USER", "bankstream") if mode == "minio"
            else os.getenv("FLOCI_ACCESS_KEY_ID", "floci"),
            "aws_secret_access_key": os.getenv("MINIO_ROOT_PASSWORD", "local_minio_password") if mode == "minio"
            else os.getenv("FLOCI_SECRET_ACCESS_KEY", "floci"),
            "region_name": os.getenv("FLOCI_S3_REGION", "us-east-1"),
            "config": Config(s3={"addressing_style": "path"}, connect_timeout=5, read_timeout=10),
        }
    elif mode != "aws":
        raise ValueError(f"Unsupported S3_AUTH_MODE: {mode}")
    client = boto3.client("s3", **options)
    try:
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket=path.netloc, Prefix=path.path.lstrip("/"), PaginationConfig={"PageSize": 1000}
        )
        committed_batches = set()
        batches_with_data = set()
        prefix = path.path.lstrip("/").rstrip("/") + "/"
        for page in pages:
            for item in page.get("Contents", []):
                key = item["Key"]
                relative = key.removeprefix(prefix)
                batch, separator, remainder = relative.partition("/")
                if not separator or not batch.startswith("batch_id="):
                    continue
                if remainder == "_SUCCESS":
                    committed_batches.add(batch)
                elif remainder.endswith(".parquet") and "/_temporary/" not in "/" + remainder:
                    batches_with_data.add(batch)
                if batch in committed_batches and batch in batches_with_data:
                    return True
        return False
    except (EndpointConnectionError, ConnectTimeoutError):
        return False
    except ClientError as error:
        if error.response["Error"]["Code"] in {"NoSuchBucket", "ServiceUnavailable", "503"}:
            return False
        raise
