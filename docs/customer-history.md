# Point-in-time customer history

The optional `history` synthetic profile simulates repeat customers, transaction bursts and noisy labels influenced by prior activity. It is a controlled simulation. Its labels do not represent confirmed fraud.

## Feature definitions

For each transaction, the shared history module uses the same customer and currency, within seven days strictly before the transaction timestamp.

- Transaction count over 24 hours and seven days
- Difference between log current amount and log historical average
- Whether the current country is new within the available history
- Whether any history is available

Events at the same timestamp are excluded. Customers without history receive zero aggregates and an availability indicator of zero. Customer IDs are lookup keys and never model features. The history model uses past unlabeled events from Silver for both training and serving. Historical corrections or late arrivals can change retrospective features; a production system needs a defined event-time watermark and versioned feature store.

## Compare and run

`PYTHONPATH=src:ml python scripts/compare-history.py --count 12000 --seed 91` compares the behavioral and history models using chronological splits. Install the ML requirements in the environment first. Selection uses validation average precision and thresholds use a 10% validation false-positive budget.

Publish the optional profile with `PYTHONPATH=src .venv/bin/python -m bankstream.producer --profile history --count 12000 --seed 113`. Wait for the Spark stream and trigger the lakehouse DAG. Train with the history variant and an explicit customer prefix using the script below. The H prefix separates this synthetic profile from the older C-prefixed sample. Multiple seeds using the same prefix share customer histories, so isolate datasets when comparing runs.

`./scripts/train-history.sh H`

The API requires `customer_id` for the history model and queries Silver for prior events. The dashboard refreshes scored samples on demand and every 30 seconds while visible. This is local batch-backed lookup, with no continuous scoring consumer or production feature store.

## Controlled comparison

Seed 91, 7,200 / 2,400 / 2,400 chronological rows:

| Holdout metric | Behavioral | History |
|---|---:|---:|
| Average precision | 0.1581 | 0.1633 |
| Precision | 0.1892 | 0.2065 |
| Recall | 0.2857 | 0.2602 |
| False-positive rate | 0.1089 | 0.0889 |

Validation average precision selected the history model. Holdout precision and false-positive rate improved, while recall decreased. These synthetic results do not establish real-world fraud detection performance.

## Local deployment results

On 18 December 2026, 12,000 history events with seed 113 reached Silver. The Spark local output was repartitioned to limit small files, and the batch was rerun after verifying the committed Kafka offset. The model was trained on the H-prefixed rows.

- MLflow run: `def3e68810fd4c5eb421374b6b023cb7`
- Chronological split: 7,200 / 2,400 / 2,400
- Holdout precision: 0.1902
- Holdout recall: 0.2533
- Holdout average precision: 0.1749
- Holdout false-positive rate: 0.1138
- Holdout F1: 0.2172

The test false-positive rate exceeded the 10% validation budget. The health endpoint was healthy, the risk review returned 100 scores, and the single-score endpoint matched the review score for a sampled transaction. Missing customer IDs returned HTTP 422. The core suite passed 4 tests and the ML suite passed 7 tests.
