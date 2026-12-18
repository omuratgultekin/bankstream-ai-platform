# Local behavioral run

On 18 December 2026, OrbStack Compose was started and 10,000 behavioral events (seed 73) were published to Kafka. Airflow run `behavioral_demo_20261218T212024Z` completed successfully.

## Lakehouse

- Bronze input: 11,000 rows reported by the batch
- Silver: 11,000 rows, zero duplicate IDs, null IDs, invalid amounts or missing dimensions
- Gold: 140 aggregate rows
- The batch reported 943 duplicate Bronze rows; the quality gate resolved them before Silver. Bronze input and duplicate counters are reported by the existing batch implementation.

## Active model

MLflow run `116702a727044560bbfb1ffded60cd17` was trained on the combined Silver data, including the older baseline sample. The chronological split was 6,600 / 2,200 / 2,200 rows.

| Holdout metric | Result |
|---|---:|
| Precision | 0.0759 |
| Recall | 0.1269 |
| Average precision | 0.0949 |
| False-positive rate | 0.1002 |
| F1 | 0.0950 |

The mixed-data model performs poorly on this holdout. See the separate [behavioral-only evaluation](behavioral-evaluation.md) for seed 42. Neither run measures real fraud detection.

## Dashboard and checks

- `GET /health` returned healthy with the active run ID.
- `GET /dashboard/risk-review?limit=100` returned 100 scored rows, 7 model flags, threshold 0.5095.
- The dashboard HTML contained the Model risk review panel.
- Existing core tests passed, 2 of 2.
- Existing ML tests passed, 4 of 4.

A local S3 catalog region default was added after the first Airflow attempt failed to resolve an AWS SDK region. The successful run used the fix. The SQS integration and GitHub-hosted CI were not exercised in this run.
