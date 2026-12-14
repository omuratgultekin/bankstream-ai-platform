# BankStream AI architecture

The repository README and GitHub file preview use this coloured SVG so the
diagram loads without Mermaid's interactive renderer.

![BankStream AI end-to-end architecture](images/bankstream-architecture.svg)

Editable diagram source: [`architecture.mmd`](architecture.mmd).

Solid arrows show the implemented M1–M5 data and model flow. Dashed arrows
show orchestration/catalog relationships or optional future environments.
The project uses deterministic synthetic data; model scores are portfolio
demonstrations, not verified banking fraud decisions. Google Colab is optional
for training; M5 runs Kafka, Spark streaming, MinIO, PostgreSQL, MLflow, and
FastAPI on local OrbStack Kubernetes. Airflow, Trino, and Superset remain on
Compose. AWS and Azure remain later deployment phases.
