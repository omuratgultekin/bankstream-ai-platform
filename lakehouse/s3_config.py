"""Build Hadoop S3A settings for local S3-compatible storage or AWS IAM roles."""

from __future__ import annotations

import os
from collections.abc import Mapping


def s3a_options(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return ``fs.s3a`` properties without putting AWS keys in Spark config.

    Local MinIO remains the default. Floci uses its local AWS-compatible S3 API
    with explicit throwaway credentials. In AWS mode, omit endpoint and
    credentials so Hadoop S3A can use the runtime's AWS credential chain.
    """
    env = os.environ if environ is None else environ
    mode = env.get("S3_AUTH_MODE", "minio").strip().lower()
    if mode in {"minio", "floci"}:
        endpoint = env.get(
            "S3_ENDPOINT",
            "http://host.docker.internal:4566" if mode == "floci" else "http://minio:9000",
        )
        if mode == "floci":
            access_key = env.get("FLOCI_ACCESS_KEY_ID", "floci")
            secret_key = env.get("FLOCI_SECRET_ACCESS_KEY", "floci")
        else:
            access_key = env.get("MINIO_ROOT_USER", "bankstream")
            secret_key = env.get("MINIO_ROOT_PASSWORD", "local_minio_password")
        options = {
            "fs.s3a.endpoint": endpoint,
            "fs.s3a.access.key": access_key,
            "fs.s3a.secret.key": secret_key,
            "fs.s3a.path.style.access": "true",
            "fs.s3a.connection.ssl.enabled": str(endpoint.startswith("https://")).lower(),
            "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        }
        if mode == "floci":
            options["fs.s3a.endpoint.region"] = (
                env.get("FLOCI_S3_REGION")
                or env.get("AWS_REGION")
                or env.get("AWS_DEFAULT_REGION")
                or "us-east-1"
            )
        return options
    if mode == "aws":
        # AWS remains endpoint-free by default. Supplying an explicit endpoint
        # opts into an S3-compatible service such as Floci's EMR-local runner.
        endpoint = env.get("S3_ENDPOINT")
        options = {
            "fs.s3a.path.style.access": env.get(
                "S3_PATH_STYLE_ACCESS", "true" if endpoint else "false"
            ).strip().lower(),
            "fs.s3a.connection.ssl.enabled": env.get(
                "S3_SSL_ENABLED",
                str(endpoint.startswith("https://") if endpoint else True).lower(),
            ).strip().lower(),
        }
        if endpoint:
            options["fs.s3a.endpoint"] = endpoint
        region = env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION")
        if region:
            options["fs.s3a.endpoint.region"] = region
        return options
    raise ValueError(f"Unsupported S3_AUTH_MODE={mode!r}; expected 'minio', 'floci', or 'aws'")


def apply_s3a_options(hadoop_configuration, environ: Mapping[str, str] | None = None) -> None:
    """Apply S3A settings to a Spark Hadoop configuration object."""
    for key, value in s3a_options(environ).items():
        hadoop_configuration.set(key, value)
