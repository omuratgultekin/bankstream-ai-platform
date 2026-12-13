#!/usr/bin/env python3
"""Trigger the Airflow M2 DAG and assert Silver/Gold results through Trino."""

import json
import os
import sys
import urllib.error
import urllib.request

BASE_URL = os.getenv("TRINO_URL", "http://localhost:8081")
USER = "bankstream-m2-acceptance"


def trino_query(sql: str) -> list[list[object]]:
    request = urllib.request.Request(
        f"{BASE_URL}/v1/statement",
        data=sql.encode(),
        headers={
            "X-Trino-User": USER,
            "X-Trino-Catalog": "iceberg",
            "X-Trino-Schema": "silver",
            "Content-Type": "text/plain; charset=utf-8",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = json.load(response)
    rows = []
    while True:
        if payload.get("error"):
            raise RuntimeError(payload["error"].get("message", str(payload["error"])))
        rows.extend(payload.get("data", []))
        next_uri = payload.get("nextUri")
        if not next_uri:
            return rows
        with urllib.request.urlopen(next_uri, timeout=60) as response:
            payload = json.load(response)


def main() -> None:
    silver = trino_query(
        "SELECT count(*), count(DISTINCT transaction_id), "
        "sum(CASE WHEN amount < 0 THEN 1 ELSE 0 END) "
        "FROM iceberg.silver.transactions"
    )[0]
    gold = trino_query(
        "SELECT count(*), sum(transaction_count), sum(suspicious_count) "
        "FROM iceberg.gold.daily_transaction_summary"
    )[0]
    print(
        "M2_TRINO_RESULT "
        f"silver_rows={silver[0]} unique_ids={silver[1]} invalid_amounts={silver[2]} "
        f"gold_groups={gold[0]} gold_transactions={gold[1]} suspicious={gold[2]}"
    )
    if int(silver[0]) != 1000 or int(silver[1]) != 1000 or int(silver[2] or 0) != 0:
        raise SystemExit("FAIL: Silver quality/count checks did not match the M1 1,000-event acceptance set")
    if int(gold[0]) < 1 or int(gold[1]) != 1000:
        raise SystemExit("FAIL: Gold aggregation did not reconcile to 1,000 Silver transactions")
    print("PASS: Trino read both Iceberg tiers and Gold reconciled to Silver")


if __name__ == "__main__":
    try:
        main()
    except (OSError, urllib.error.URLError, RuntimeError, IndexError, TypeError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        raise SystemExit(1)
