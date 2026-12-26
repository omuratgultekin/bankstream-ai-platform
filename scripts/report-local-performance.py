#!/usr/bin/env python3
"""Capture local Compose resource usage and sequential scoring latency."""
import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import time
import urllib.request


def token():
    if "BANKSTREAM_API_TOKEN" in os.environ:
        return os.environ["BANKSTREAM_API_TOKEN"]
    path = Path(".env")
    if path.exists():
        for line in path.read_text().splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() == "BANKSTREAM_API_TOKEN":
                return value.strip().strip("\"'")
    return ""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples must be positive")
    env = {**os.environ, "DOCKER_CONTEXT": os.getenv("DOCKER_CONTEXT", "orbstack")}

    def docker(*command):
        return subprocess.check_output(["docker", *command], env=env, text=True).strip()

    ids = docker("ps", "--filter", "label=com.docker.compose.project=bankstream-ai", "-q").split()
    if not ids:
        raise SystemExit("No running bankstream-ai Compose containers found.")
    stats = [json.loads(line) for line in docker(
        "stats", "--no-stream", "--format", "{{json .}}", *ids
    ).splitlines()]
    headers = {"Content-Type": "application/json"}
    if token():
        headers["Authorization"] = "Bearer " + token()
    payload = json.dumps({
        "event_time": "2025-01-05T12:00:00Z", "customer_id": "C000001",
        "amount": 125.0, "currency": "GBP", "merchant_category": "grocery", "country": "GB",
    }).encode()
    request = urllib.request.Request(args.api.rstrip("/") + "/score", data=payload, headers=headers)
    elapsed = []
    for _ in range(args.samples):
        start = time.perf_counter()
        with urllib.request.urlopen(request, timeout=30) as response:
            result = json.load(response)
            if response.status != 200 or "risk_score" not in result:
                raise SystemExit("Scoring response was invalid.")
        elapsed.append((time.perf_counter() - start) * 1000)
    elapsed.sort()
    p95 = elapsed[math.ceil(len(elapsed) * .95) - 1]
    lines = [
        "# Local performance snapshot", "",
        f"Captured {datetime.now(timezone.utc).isoformat(timespec='seconds')} on {platform.system()} {platform.machine()}.",
        "", "## Container snapshot", "",
        "Docker reports instantaneous CPU and memory usage for the bankstream-ai Compose project. "
        "Kubernetes pods are outside this snapshot. Values depend on the running workload.",
        "", "| Container | CPU | Memory usage / limit |", "|---|---:|---|",
    ]
    lines.extend(f"| {row['Name']} | {row['CPUPerc']} | {row['MemUsage']} |"
                 for row in sorted(stats, key=lambda row: row["Name"]))
    lines.extend(["", "## Scoring API", "",
                  f"{args.samples} sequential HTTP requests, including network and response decoding.",
                  f"Mean {statistics.mean(elapsed):.2f} ms, p50 {statistics.median(elapsed):.2f} ms, p95 {p95:.2f} ms.",
                  "", "This small local sample does not estimate sustained throughput. "
                  "The benchmark uses synthetic inputs and does not publish Kafka events.", ""])
    report = "\n".join(lines)
    if args.output:
        args.output.write_text(report)
        print(f"Report written to {args.output}")
    else:
        print(report)


if __name__ == "__main__":
    main()
