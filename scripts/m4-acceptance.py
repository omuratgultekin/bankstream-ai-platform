#!/usr/bin/env python3
"""Verify the running M4 stack through its public local endpoints."""
from __future__ import annotations

import json
import os
from pathlib import Path
import statistics
import time
import urllib.error
import urllib.request

API = os.getenv("BANKSTREAM_API_URL", "http://127.0.0.1:8000")
MLFLOW = os.getenv("BANKSTREAM_MLFLOW_URL", "http://127.0.0.1:5000")


def api_token() -> str:
    """Read the local token without printing it or requiring shell exports."""
    if "BANKSTREAM_API_TOKEN" in os.environ:
        return os.environ["BANKSTREAM_API_TOKEN"]
    env_file = Path(".env")
    if env_file.is_file():
        for line in env_file.read_text().splitlines():
            key, separator, value = line.partition("=")
            if separator and key.strip() == "BANKSTREAM_API_TOKEN":
                return value.strip().strip("\"'")
    return ""


def request(path: str, body: dict | None = None) -> tuple[int, object, float]:
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    token = api_token()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(API + path, data=data, headers=headers)
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            raw = response.read().decode()
            status = response.status
    except urllib.error.HTTPError as exc:
        raw, status = exc.read().decode(), exc.code
    elapsed_ms = (time.perf_counter() - started) * 1000
    try:
        result: object = json.loads(raw)
    except json.JSONDecodeError:
        result = raw
    return status, result, elapsed_ms


def require(ok: bool, message: str) -> None:
    if not ok:
        raise SystemExit(f"FAIL: {message}")
    print(f"PASS: {message}")


with urllib.request.urlopen(MLFLOW + "/health", timeout=5) as response:
    require(response.status == 200, "MLflow tracking server healthy")

status, dashboard_html, _ = request("/")
require(status == 200 and "Risk & data overview" in dashboard_html,
        "integrated local dashboard is served")
for asset in ("/assets/app.css", "/assets/interactions.css", "/assets/app.js"):
    asset_status, asset_body, _ = request(asset)
    require(asset_status == 200 and len(asset_body) > 100,
            f"dashboard asset is served: {asset.rsplit('/', 1)[-1]}")
require("transaction-search" in dashboard_html and "transaction-dialog" in dashboard_html,
        "transaction search and detail dialog are present")

status, health, _ = request("/health")
require(status == 200 and health.get("status") == "ok", "model API healthy")
status, summary, _ = request("/dashboard/summary")
require(status == 200 and summary["transaction_count"] == 1000,
        "dashboard summary reads 1,000 Silver rows")
require(summary["unique_transaction_count"] == 1000,
        "dashboard summary reports unique transaction IDs")
require(summary["scenario_flag_count"] == 75,
        "dashboard summary reports synthetic scenario flags")
require(summary["invalid_amount_count"] == 0 and summary["missing_id_count"] == 0
        and summary["missing_dimension_count"] == 0,
        "dashboard Silver quality checks pass")

status, analytics, _ = request("/dashboard/analytics")
require(status == 200, "dashboard analytics aggregates available")
for group, key in (("countries", "transaction_count"), ("categories", "transaction_count"),
                   ("currencies", "transaction_count")):
    require(sum(int(row[key]) for row in analytics[group]) == 1000,
            f"dashboard {group} aggregates reconcile to Silver")
status, recent, _ = request("/dashboard/transactions?limit=5")
require(status == 200 and recent["count"] == 5 and len(recent["items"]) == 5,
        "dashboard transaction list honors the requested limit")
status, flagged, _ = request("/dashboard/transactions?limit=100&scenario_flagged=true")
require(status == 200 and flagged["count"] == 75
        and all(row["is_suspicious"] for row in flagged["items"]),
        "fraud monitor lists only generator-flagged synthetic rows")

status, info, _ = request("/model-info")
require(status == 200, "model manifest available")
require(info["model_family"] == "LogisticRegression", "baseline model loaded")
require({"train": info["split"]["train_rows"],
         "validation": info["split"]["validation_rows"],
         "test": info["split"]["test_rows"]} == {"train": 600, "validation": 200, "test": 200},
        "chronological 60/20/20 split recorded")
require(info["features"] == ["event_time", "amount", "currency", "merchant_category", "country"],
        "documented feature allow-list used")
for forbidden in ("transaction_id", "customer_id", "scenario", "is_suspicious"):
    require(forbidden not in info["features"], f"leakage field excluded: {forbidden}")
require(info["test_metrics"]["pr_auc_average_precision"] >= 0, "test average precision recorded")
require(0 <= info["test_metrics"]["false_positive_rate"] <= 1, "test false-positive rate bounded")

common = {"event_time": "2025-01-01T12:00:00Z", "currency": "USD",
          "merchant_category": "grocery", "country": "GB"}
low_status, low, _ = request("/score", {**common, "amount": 100.0})
high_status, high, _ = request("/score", {**common, "amount": 4000.0})
require(low_status == high_status == 200, "scoring accepts valid transactions")
require(0 <= low["risk_score"] <= 1 and 0 <= high["risk_score"] <= 1,
        "scoring returns probabilities in [0, 1]")
require(high["risk_score"] >= low["risk_score"], "higher amount does not reduce model score")
require(high["model_run_id"] == info["run_id"], "API reports the tracked model run")
bad_status, _, _ = request("/score", {**common, "amount": 100, "is_suspicious": True})
require(bad_status == 422, "scoring rejects target-label leakage input")

latencies = []
for _ in range(20):
    code, _, latency = request("/score", {**common, "amount": 500.0})
    require(code == 200, "repeat scoring request succeeds")
    latencies.append(latency)
ordered = sorted(latencies)
p95 = ordered[round(0.95 * (len(ordered) - 1))]
print(f"Observed local HTTP scoring latency: mean={statistics.mean(latencies):.2f} ms, p95={p95:.2f} ms (n={len(latencies)})")
print("Synthetic labels are generated scenario flags; these scores are not validated fraud predictions.")
