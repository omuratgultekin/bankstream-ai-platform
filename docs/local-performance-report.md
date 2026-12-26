# Local performance snapshot

Captured 2026-12-25T09:59:09+00:00 on Darwin arm64.

## Container snapshot

Docker reports instantaneous CPU and memory usage for the bankstream-ai Compose project. Kubernetes pods are outside this snapshot. Values depend on the running workload.

| Container | CPU | Memory usage / limit |
|---|---:|---|
| bankstream-ai-airflow-1 | 3.55% | 232.7MiB / 3GiB |
| bankstream-ai-grafana-1 | 41.14% | 98.36MiB / 15.66GiB |
| bankstream-ai-kafka-1 | 13.72% | 437.2MiB / 15.66GiB |
| bankstream-ai-minio-1 | 7.34% | 87.73MiB / 15.66GiB |
| bankstream-ai-mlflow-1 | 2.31% | 487.1MiB / 2GiB |
| bankstream-ai-model-api-1 | 0.25% | 14.18MiB / 1GiB |
| bankstream-ai-postgres-1 | 3.30% | 3.613MiB / 15.66GiB |
| bankstream-ai-prometheus-1 | 0.00% | 80.98MiB / 15.66GiB |
| bankstream-ai-risk-stream-1 | 0.72% | 14.61MiB / 15.66GiB |
| bankstream-ai-spark-1 | 19.63% | 638.3MiB / 15.66GiB |
| bankstream-ai-superset-1 | 0.06% | 186.8MiB / 3GiB |
| bankstream-ai-trino-1 | 8.11% | 417.1MiB / 3GiB |

## Scoring API

20 sequential HTTP requests, including network and response decoding.
Mean 506.90 ms, p50 300.50 ms, p95 607.24 ms.

This small local sample does not estimate sustained throughput. The benchmark uses synthetic inputs and does not publish Kafka events.
