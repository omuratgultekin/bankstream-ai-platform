"""Kafka client authentication profiles for local Kafka and AWS MSK IAM."""

from __future__ import annotations

import os


def producer_auth_config(mode: str | None = None, region: str | None = None) -> dict:
    """Return kafka-python options; IAM uses AWS's OAUTHBEARER signer and role chain."""
    auth_mode = (mode or os.getenv("KAFKA_AUTH_MODE", "plaintext")).strip().lower()
    if auth_mode == "plaintext":
        return {}
    if auth_mode != "iam":
        raise ValueError(f"Unsupported KAFKA_AUTH_MODE={auth_mode!r}; expected 'plaintext' or 'iam'")

    aws_region = region or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    if not aws_region:
        raise ValueError("AWS_REGION is required when KAFKA_AUTH_MODE=iam")

    try:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
        from kafka.net.sasl.oauth import AbstractTokenProvider
    except ImportError as error:
        raise RuntimeError(
            "MSK IAM producer dependencies are missing; install requirements-aws.txt"
        ) from error

    class MskIamTokenProvider(AbstractTokenProvider):
        def token(self) -> str:
            token, _ = MSKAuthTokenProvider.generate_auth_token(aws_region)
            return token

    return {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "OAUTHBEARER",
        "sasl_oauth_token_provider": MskIamTokenProvider(),
    }
