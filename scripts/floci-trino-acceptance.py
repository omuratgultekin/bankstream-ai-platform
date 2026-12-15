#!/usr/bin/env python3
"""Query isolated Floci-backed Iceberg tables through Trino, then drop them."""

import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

base_url = os.getenv("TRINO_URL", "http://127.0.0.1:18181")
schema = os.environ["TRINO_ACCEPTANCE_SCHEMA"]
expected = int(os.getenv("TRINO_EXPECTED_ROWS", "25"))
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
    raise SystemExit("TRINO_ACCEPTANCE_SCHEMA must be a simple SQL identifier")


def query(sql: str) -> list[list[object]]:
    request = urllib.request.Request(
        f"{base_url}/v1/statement",
        data=sql.encode(),
        headers={
            "X-Trino-User": "bankstream-floci-acceptance",
            "X-Trino-Catalog": "iceberg",
            "X-Trino-Schema": schema,
            "Content-Type": "text/plain; charset=utf-8",
        },
        method="POST",
    )
    payload = _request_json(request, timeout=30)
    rows: list[list[object]] = []
    while True:
        if payload.get("error"):
            raise RuntimeError(payload["error"].get("message", str(payload["error"])))
        rows.extend(payload.get("data", []))
        next_uri = payload.get("nextUri")
        if not next_uri:
            return rows
        payload = _request_json(next_uri, timeout=60)


def _request_json(request: urllib.request.Request | str, timeout: int) -> dict[str, object]:
    for attempt in range(60):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", errors="replace")
            if error.code == 503 and "still initializing" in body.lower() and attempt < 59:
                time.sleep(2)
                continue
            raise RuntimeError(body or str(error)) from error
    raise RuntimeError("Trino did not become ready before the query timeout")


def main() -> None:
    try:
        schemas = query("SHOW SCHEMAS FROM iceberg")
        print(f"FLOCI_TRINO_SCHEMAS {schemas}", flush=True)
        silver = query(
            f"SELECT count(*), count(DISTINCT transaction_id), "
            f"sum(CASE WHEN amount < 0 THEN 1 ELSE 0 END) "
            f"FROM iceberg.{schema}.transactions"
        )[0]
        gold = query(
            f"SELECT count(*), sum(transaction_count) "
            f"FROM iceberg.{schema}.daily_transaction_summary"
        )[0]
        print(
            "FLOCI_TRINO_RESULT "
            f"silver_rows={silver[0]} unique_ids={silver[1]} invalid_amounts={silver[2]} "
            f"gold_groups={gold[0]} gold_transactions={gold[1]}"
        )
        if int(silver[0]) != expected or int(silver[1]) != expected or int(silver[2] or 0):
            raise RuntimeError("Silver row count, uniqueness, or amount quality check failed")
        if int(gold[0]) < 1 or int(gold[1]) != expected:
            raise RuntimeError("Gold aggregation did not reconcile to Silver")
    finally:
        for cleanup_sql in (
            f"DROP TABLE IF EXISTS iceberg.{schema}.transactions",
            f"DROP TABLE IF EXISTS iceberg.{schema}.daily_transaction_summary",
            f"DROP SCHEMA IF EXISTS iceberg.{schema} CASCADE",
        ):
            try:
                query(cleanup_sql)
            except (OSError, RuntimeError, urllib.error.URLError) as error:
                print(f"WARN: Trino cleanup skipped for {cleanup_sql}: {error}", file=sys.stderr)
    print("PASS: Trino queried both Floci-backed Iceberg tables and reconciled Gold to Silver")


if __name__ == "__main__":
    try:
        main()
    except (OSError, urllib.error.URLError, RuntimeError, IndexError, TypeError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        raise SystemExit(1)
