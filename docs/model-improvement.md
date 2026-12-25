# Risk model improvement

## Approach

The baseline and candidate use the same chronological windows. The candidate adds interpretable signals for high amounts, overnight activity, online transactions, cross-border activity and overnight online transactions. These signals reflect the synthetic generator's assumptions and need independent validation on real data.

Both comparison thresholds maximize validation recall subject to a 10% validation false-positive rate. Model selection uses validation average precision. Holdout metrics are reported after selection. A validation budget does not guarantee the same rate on future data.

## Controlled comparison

Run `PYTHONPATH=src:ml python scripts/compare-risk-models.py --count 10000 --seed 42` with the ML dependencies installed.

| Metric | Baseline | Candidate |
|---|---:|---:|
| Validation average precision | 0.1086 | 0.1151 |
| Holdout average precision | 0.0967 | 0.0985 |
| Holdout precision | 0.1304 | 0.1271 |
| Holdout recall | 0.2077 | 0.2308 |
| Holdout false-positive rate | 0.0963 | 0.1102 |

The candidate was selected by validation average precision. The holdout gain is small, and the false-positive rate exceeded the validation budget.

## Repeat comparison

The comparison was rerun locally in the ML image with networking disabled. The results above reproduced with seed 42. The [customer history comparison](customer-history.md) also reproduced on seed 91. History improved holdout precision from 18.92% to 20.65% and reduced the false-positive rate from 10.89% to 8.89%, while recall fell from 28.57% to 26.02%. No model was promoted during these experiments. A precision and recall acceptance gate would reject this candidate against that behavioral baseline.

## Local deployment

The active run `0cb924d0d4064a55b4231a587eda4838` used Silver rows from 2 January 2025 onward to exclude the earlier baseline sample. The cutoff is specific to this local dataset. Its 5,136 / 1,712 / 1,712 chronological split produced holdout precision 0.1746, recall 0.1880, average precision 0.1351 and false-positive rate 0.0652. The threshold was 0.6154.

With services and Silver data available, use `./scripts/train-behavioral.sh <UTC-timestamp>` to train and activate a new model. Choose a cutoff appropriate for your data. The script replaces the active model manifest and restarts the local API. Ordinary `train-m4.sh` uses the baseline defaults.

The dashboard health endpoint loaded the new run. The risk-review endpoint returned 100 scored rows and 5 flags in the observed sample. These are synthetic results and do not establish production fraud detection quality.
