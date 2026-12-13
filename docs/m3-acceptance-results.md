# M3 acceptance results

**Run date:** 2026-12-13 (local Mac / OrbStack, Linux ARM64 containers)  
**Outcome:** PASS

## Deployment

- Superset 6.1.0 started through Docker Compose profile `m3`, together with profile `m2` for Trino.
- Superset health endpoint returned `OK`; Docker reported the service `healthy`.
- Local UI: `http://localhost:8082` (credentials generated into ignored `.env`; values are not recorded here).
- Superset metadata, connection, datasets, 8 charts, and published dashboard were provisioned in persistent volume `superset-home`.

## Acceptance checks

Executed `./scripts/m3-acceptance.sh`:

| Check | Observed result |
|---|---:|
| Silver transaction rows | 1,000 |
| Distinct transaction IDs | 1,000 |
| Invalid negative amounts | 0 |
| Gold aggregate groups | 20 |
| Gold transaction reconciliation | 1,000 |
| Synthetic suspicious scenario flags | 75 |
| Superset Trino connection test | PASS (`OK`) |
| Superset datasets | 2: `silver.transactions`, `gold.daily_transaction_summary` |
| Dashboard | 1: `BankStream Transaction Monitoring` |
| Chart definitions and executed Trino-backed chart queries | 8 / 8 PASS |
| Browser dashboard render | 8 / 8 charts loaded with no data/render errors |

Chart query checks covered average transaction amount, synthetic suspicious event total, synthetic suspicious rate by merchant category, synthetic suspicious count by country, total transaction count, transactions by country, transactions per minute, and volume by merchant category. A browser check also confirmed all eight charts rendered; merchant-category rates displayed as percentages (4.42%–10.58%).

`PYTHONPATH=src .venv/bin/python -m pytest -q` also passed (2 tests). Python compilation, shell syntax, Compose config validation, and `git diff --check` passed.

The data and suspicious labels are deterministic synthetic portfolio scenarios, not observed bank activity or verified fraud. The generated sample spans about 16 minutes and 40 seconds on one date, so its timeline is a sample window rather than an operational trend.
