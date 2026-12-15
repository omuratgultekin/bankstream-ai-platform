"""Build Hadoop S3A settings for local S3-compatible storage or AWS IAM roles."""

from __future__ import annotations

import os
from collections.abc import Mapping


def s3a_options(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return ``fs.s3a`` properties without putting AWS keys in Spark config.

    Local MinIO remains the default. In AWS mode, omit endpoint and credentials
    so Hadoop S3A can use its default AWS credential chain (including the job's
    short-lived IAM role credentials).
    """
    env = os.environ if environ is None else environ
    mode = env.get("S3_AUTH_MODE", "minio").strip().lower()
    if mode == "minio":
        endpoint = env.get("S3_ENDPOINT", "http://minio:9000")
        return {
            "fs.s3a.endpoint": endpoint,
            "fs.s3a.access.key": env.get("MINIO_ROOT_USER", "bankstream"),
            "fs.s3a.secret.key": env.get("MINIO_ROOT_PASSWORD", "local_minio_password"),
            "fs.s3a.path.style.access": "true",
            "fs.s3a.connection.ssl.enabled": str(endpoint.startswith("https://")).lower(),
            "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        }
    if mode == "aws":
        options = {
            "fs.s3a.path.style.access": "false",
            "fs.s3a.connection.ssl.enabled": "true",
        }
        region = env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION")
        if region:
            options["fs.s3a.endpoint.region"] = region
        return options
    raise ValueError(f"Unsupported S3_AUTH_MODE={mode!r}; expected 'minio' or 'aws'")


def apply_s3a_options(hadoop_configuration, environ: Mapping[str, str] | None = None) -> None:
    """Apply S3A settings to a Spark Hadoop configuration object."""
    for key, value in s3a_options(environ).items():
        hadoop_configuration.set(key, value)
