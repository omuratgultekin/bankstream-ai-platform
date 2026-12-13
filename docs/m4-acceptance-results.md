# M4 acceptance results

**Result: PASS · Local Docker Compose on OrbStack · 2026-12-13**

M4 reads curated transactions from `iceberg.silver.transactions`, trains a scikit-learn LogisticRegression pipeline, records it in MLflow, and serves inference through FastAPI. The full workflow is repeatable with `./scripts/m4-acceptance.sh`; `./scripts/train-m4.sh` records a fresh run from Silver.

## Observed training run

- Silver input: **1,000** transactions, ordered by event time.
- Chronological partitions: train **600** (00:00:00–00:09:59 UTC), validation **200** (00:10:00–00:13:19 UTC), test **200** (00:13:20–00:16:39 UTC).
- Features: event time, amount, currency, merchant category, and country. Transaction/customer IDs, scenario, and the label are excluded.
- Validation threshold selected by maximum F1: **0.89596**; validation F1: **1.00**.
- Test set: precision **1.00**, recall **1.00**, average precision (PR-AUC proxy) **1.00**, false-positive rate **0.00**, F1 **1.00**.
- Training-process single-row inference latency: mean **4.86 ms**, p95 **7.34 ms** (100 calls).
- Local HTTP API scoring latency: mean **8.97 ms**, p95 **10.41 ms** (20 calls).
- Services: MLflow and FastAPI healthy. API rejected an `is_suspicious` request field with HTTP **422** and returned valid probabilities in **[0, 1]**.
- Model run ID: `0ea55e3ac98041ed8ba7f410c5671bbf`.

## Acceptance commands and outcomes

Ran `./scripts/m4-acceptance.sh` successfully:

- Existing M2 check: **1,000** Silver rows, **1,000** unique IDs, no negative amounts, **20** Gold groups, and **75** synthetic scenario flags; reconciliation passed.
- Existing M3 check: Trino connection, two datasets, dashboard, and all **8** chart queries passed.
- M4 unit tests: **4 passed**.
- M4 runtime checks: MLflow/API health, tracked model load, temporal partition and feature allow-list, leakage exclusion, scoring validation, run ID, and 20 repeated scoring calls passed.

## Interpretation and limits

The perfect holdout metrics are expected from this demo's synthetic generator: its suspicious scenario labels are strongly tied to generated amount ranges. They do not show detection of real fraud, generalization to banking data, or a bank-grade decision threshold. Real-world usefulness cannot be evaluated without representative, independently labeled data, drift monitoring, calibration, and an operational validation process. The scores are demo outputs only.

The local MLflow store and model artifacts persist in the Compose volume `mlflow-data`. The tracking UI is http://127.0.0.1:5000 and the scoring API docs are http://localhost:8000/docs. Google Colab remains optional; M5 Kubernetes and later AWS/Azure deployment are not part of this acceptance run.
