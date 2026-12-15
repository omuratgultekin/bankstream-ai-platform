"""Spark Kafka source options for local plaintext Kafka or AWS MSK IAM."""

from __future__ import annotations

import os
from collections.abc import Mapping


def kafka_source_options(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    env = os.environ if environ is None else environ
    mode = env.get("KAFKA_AUTH_MODE", "plaintext").strip().lower()
    if mode == "plaintext":
        return {}
    if mode != "iam":
        raise ValueError(f"Unsupported KAFKA_AUTH_MODE={mode!r}; expected 'plaintext' or 'iam'")

    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "AWS_MSK_IAM",
        "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
        "kafka.sasl.client.callback.handler.class": (
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        ),
    }
