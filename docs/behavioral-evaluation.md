# Behavioral synthetic evaluation

Executed in the existing local ML container with network disabled on 18 December 2026.

- Command: `PYTHONPATH=src:ml python scripts/evaluate-behavioral.py --count 10000 --seed 42`
- Chronological split: 6,000 train, 2,000 validation, 2,000 test
- Validation-selected threshold: 0.5565
- Test precision: 0.0892
- Test recall: 0.6077
- Test average precision: 0.0967
- Test false-positive rate: 0.4316
- Test F1: 0.1555

The model produces many false positives on this synthetic profile. These metrics describe a simulation and do not establish real-world fraud detection performance. The threshold maximizes validation F1, which may be unsuitable for a review team with limited capacity.
