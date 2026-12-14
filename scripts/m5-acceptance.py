#!/usr/bin/env python3
"""Acceptance checks for the local Kubernetes-hosted M4 scoring API."""

import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base = os.getenv("BANKSTREAM_M5_URL", "http://127.0.0.1:18000")


def get(path):
    with urlopen(base + path, timeout=10) as response:
        return response.status, json.loads(response.read())


status, health = get("/health")
assert status == 200 and health["status"] == "ok", health
print(f"PASS Kubernetes API health: model run {health['model_run_id']}")

status, model = get("/model-info")
assert status == 200 and model["run_id"] == health["model_run_id"], model
assert "synthetic" in model["label_semantics"].lower(), model
print("PASS model manifest and synthetic-label caveat")

payload = {
    "event_time": "2026-12-14T12:00:00Z",
    "amount": 42.5,
    "currency": "GBP",
    "merchant_category": "grocery",
    "country": "GB",
}
request = Request(base + "/score", data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"})
with urlopen(request, timeout=10) as response:
    score = json.loads(response.read())
assert 0 <= score["risk_score"] <= 1, score
assert score["model_run_id"] == health["model_run_id"], score
assert score["label_semantics"].startswith("synthetic"), score
print(f"PASS live Kubernetes scoring: risk_score={score['risk_score']:.4f}, flagged={score['flagged_by_model']}")

bad_request = Request(base + "/score", data=json.dumps({**payload, "amount": -1}).encode(), headers={"Content-Type": "application/json"})
try:
    urlopen(bad_request, timeout=10)
except HTTPError as error:
    assert error.code == 422, error.code
    print("PASS request validation rejects invalid amounts")
else:
    raise AssertionError("Invalid amount was accepted")
