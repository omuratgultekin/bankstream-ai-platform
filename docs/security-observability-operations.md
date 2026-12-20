# Local risk operations

The risk-stream worker scores Kafka events and stores results and review history in the local SQLite volume. The console at http://localhost:8000 shows flagged transactions, their explanations and review actions. The model flag is a synthetic-data model prediction, not confirmed fraud.

## Start and authenticate

From the repository root, with OrbStack and the existing M2/M4 services running:

```bash
cp -n .env.example .env
./scripts/init-local-security.sh
./scripts/train-history.sh H
DOCKER_CONTEXT=orbstack docker compose --profile m2 --profile m4 --profile risk-stream --profile observability up -d --build model-api risk-stream prometheus grafana
```

Training requires a populated Silver table. After retraining, restart risk-stream to load the new model. In the console's settings dialog enter BANKSTREAM_API_TOKEN and BANKSTREAM_REVIEW_TOKEN from your private .env. Tokens are held in browser session storage. Do not commit .env or share the values. Grafana uses user `admin` and GRAFANA_ADMIN_PASSWORD from .env on first initialization. Changing the environment variable does not reset an existing Grafana database password.

## Review and explain

The alert queue supports new → acknowledged → closed, with an audit entry for each transition. The reviewer name is supplied by the operator. GET /alerts lists flagged scores for the active model. POST /alerts/{transaction_id}/review requires the bearer token and X-Review-Token. POST /explain returns the linear model's interventional SHAP contributions in log-odds space. The baseline, displayed contributions and remaining contribution sum to the model log odds. Explanations describe model behavior and do not establish causation. Models trained before explainability was added need retraining.

## Monitoring and recovery

- [Prometheus](http://localhost:9090) scrapes the API metrics.
- [Grafana](http://localhost:3000) includes a provisioned BankStream dashboard.
- Metrics include HTTP status classes, request duration, stored scores, flags, rejected records and worker heartbeat age. Counts reflect the local store, and HTTP counters reset on API restart.
- With the history generator environment installed and the stack running, `./scripts/risk-recovery-check.sh 113 12352` publishes an unused synthetic event, restarts the worker and replays it. Choose an unused index. The check verifies a single stored score and zero Kafka consumer lag. It changes the running local worker and adds test data.

## Security boundaries

The API bearer token is optional if left blank, so initialize .env before starting the API. Review writes fail closed without the separate reviewer token. Health, metrics and API documentation remain public on the local binding. Shared tokens and a self-reported reviewer name do not provide individual identity, TLS or production-grade audit guarantees. Keep ports on loopback. A cloud deployment needs TLS, identity-based authorization, secret management and durable centralized audit storage.

## Local release

`./scripts/deploy-local-release.sh H` builds and tests the ML image, trains a history model using the specified customer prefix, and restarts the local services. It replaces the active local model. The GitHub release workflow is manually triggered and publishes an amd64/arm64 image to GHCR. It does not deploy to AWS. GitHub Actions execution and registry publication require a remote run.

## Model acceptance

Training compares the candidate and active models on the same candidate test rows after the active model's validation period. Each model uses its saved decision threshold. The candidate becomes active only if both precision and recall are at least as high as the active model's. Ties pass. If the shared window lacks either synthetic label, the active model stays in place. The first training run initializes the active model.

The trainer records the decision in MLflow as `model-acceptance.json` and saves the candidate manifest beside the active manifest as `manifest-candidate.json`. A rejected candidate remains available for investigation. The active manifest changes atomically on acceptance. Restart the API and risk worker when switching a running deployment to the accepted model.

The comparison uses synthetic labels and can reuse prior test rows. A fresh evaluation window is preferable when repeatedly selecting models for deployment.
