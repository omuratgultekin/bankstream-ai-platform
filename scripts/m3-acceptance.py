#!/usr/bin/env python3
"""Check the running Superset API, Trino connection, and provisioned assets."""

import json
import os
from pathlib import Path
import sys
import http.cookiejar
import urllib.error
import urllib.request

BASE_URL = os.getenv("SUPERSET_URL", "http://localhost:8082")
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def load_env() -> dict[str, str]:
    values = {}
    for line in (Path(__file__).resolve().parents[1] / ".env").read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            values[key] = value
    return values


def request(path: str, token: str, method="GET", payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    with OPENER.open(req, timeout=90) as response:
        raw = response.read()
        return json.loads(raw) if raw else {}


def main() -> None:
    env = load_env()
    login = urllib.request.Request(
        f"{BASE_URL}/api/v1/security/login",
        data=json.dumps(
            {
                "username": env["SUPERSET_ADMIN_USERNAME"],
                "password": env["SUPERSET_ADMIN_PASSWORD"],
                "provider": "db",
                "refresh": True,
            }
        ).encode(),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with OPENER.open(login, timeout=30) as response:
        token = json.load(response)["access_token"]
    csrf = request("/api/v1/security/csrf_token/", token)["result"]

    def post(path, payload):
        data = json.dumps(payload).encode()
        req = urllib.request.Request(
            f"{BASE_URL}{path}",
            data=data,
            method="POST",
            headers={
                "Authorization": f"Bearer {token}",
                "X-CSRFToken": csrf,
                "X-CSRF-Token": csrf,
                "Referer": BASE_URL,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        with OPENER.open(req, timeout=90) as response:
            return json.load(response)

    db_test = post(
        "/api/v1/database/test_connection/",
        {
            "sqlalchemy_uri": "trino://superset@trino:8080/iceberg",
            "database_name": "BankStream acceptance test",
            "configuration_method": "sqlalchemy_form",
            "extra": json.dumps({"metadata_params": {}, "engine_params": {}}),
        },
    )
    db_text = json.dumps(db_test).lower()
    if not ("success" in db_text or "connection looks good" in db_text or '"ok"' in db_text):
        raise RuntimeError(f"Trino connection test failed: {db_test}")

    def results(endpoint):
        payload = request(endpoint, token)
        result = payload.get("result", [])
        return result if isinstance(result, list) else result.get("result", [])

    databases = results("/api/v1/database/")
    datasets = results("/api/v1/dataset/")
    charts = results("/api/v1/chart/")
    dashboards = results("/api/v1/dashboard/")
    names = {item.get("table_name") for item in datasets}
    chart_names = {item.get("slice_name") for item in charts}
    supported_viz_types = {"echarts_timeseries_line", "pie", "big_number_total", "table"}
    invalid_viz_types = {
        (item.get("slice_name"), item.get("viz_type"))
        for item in charts
        if item.get("viz_type") not in supported_viz_types
    }
    if invalid_viz_types:
        raise RuntimeError(f"Unsupported dashboard visualization types: {invalid_viz_types}")
    dashboard_names = {item.get("dashboard_title") for item in dashboards}
    if "BankStream Trino" not in {item.get("database_name") for item in databases}:
        raise RuntimeError("BankStream Trino connection was not provisioned")
    if not {"transactions", "daily_transaction_summary"}.issubset(names):
        raise RuntimeError(f"Expected Silver and Gold datasets, got: {names}")
    expected_charts = {
        "Transactions per minute",
        "Transactions by country",
        "Synthetic suspicious transactions by country",
        "Total transactions",
        "Average transaction amount",
        "Volume by merchant category",
        "Synthetic suspicious rate by category",
        "Synthetic suspicious events",
    }
    if not expected_charts.issubset(chart_names):
        raise RuntimeError(f"Missing charts: {expected_charts - chart_names}")
    if "BankStream Transaction Monitoring" not in dashboard_names:
        raise RuntimeError(f"Dashboard missing: {dashboard_names}")

    # Execute chart queries via Superset's query context API.
    chart_ids = {item["slice_name"]: item["id"] for item in charts}
    for name in sorted(expected_charts):
        chart = request(f"/api/v1/chart/{chart_ids[name]}", token)["result"]
        raw_form_data = chart.get("form_data") or chart.get("params")
        if not raw_form_data:
            raise RuntimeError(f"Chart {name} has no form data; fields={sorted(chart)}")
        form_data = json.loads(raw_form_data) if isinstance(raw_form_data, str) else raw_form_data
        datasource_id = form_data["datasource"]
        if isinstance(datasource_id, str) and "__" in datasource_id:
            datasource_id = int(datasource_id.split("__", 1)[0])
        query_context = {
            "datasource": {
                "id": datasource_id,
                "type": "table",
            },
            "queries": [
                {
                    "filters": [],
                    "extras": {"having": "", "where": ""},
                    "applied_time_extras": {},
                    "columns": form_data.get("groupby", form_data.get("columns", [])),
                    "metrics": form_data.get("metrics", [form_data.get("metric")]),
                    "orderby": [],
                    "annotation_layers": [],
                    "row_limit": 10000,
                    "series_columns": [],
                    "series_limit": 0,
                    "order_desc": True,
                    "url_params": {},
                    "custom_params": {},
                    "custom_form_data": {},
                    "time_range": "No filter",
                    "is_timeseries": form_data.get("viz_type", "").startswith("echarts_timeseries"),
                    "granularity": form_data.get("granularity_sqla"),
                    "time_grain": form_data.get("time_grain_sqla"),
                }
            ],
            "form_data": form_data,
            "result_format": "json",
            "result_type": "full",
        }
        query_result = post("/api/v1/chart/data", query_context)
        if query_result.get("result") and query_result["result"][0].get("error"):
            raise RuntimeError(f"Chart query failed for {name}: {query_result['result'][0]['error']}")
        if query_result.get("error"):
            raise RuntimeError(f"Chart query failed for {name}: {query_result['error']}")
        print(f"PASS: rendered chart query: {name}")

    print(
        "M3_SUPERSET_RESULT "
        f"database_connections={len(databases)} datasets={len(expected_charts)//4} "
        f"charts={len(expected_charts)} dashboards={len(dashboard_names)}"
    )
    print("PASS: Superset login, Trino connection, datasets, dashboard, and chart queries")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, TypeError, ValueError, urllib.error.URLError, RuntimeError) as error:
        detail = error.read().decode(errors="replace") if isinstance(error, urllib.error.HTTPError) else ""
        print(f"FAIL: {error} {detail[:1000]}", file=sys.stderr)
        raise SystemExit(1)
