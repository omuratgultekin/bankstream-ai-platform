"""Evaluate the optional synthetic profile without publishing a model to MLflow."""
import argparse
import json

import pandas as pd

from bankstream.events import generate_transactions
from bankstream_ml.features import RAW_FEATURES
from bankstream_ml.training import binary_metrics, build_model, choose_threshold, chronological_split


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    frame = pd.DataFrame(generate_transactions(args.count, args.seed, profile="behavioral"))
    train, validation, test = chronological_split(frame)
    for partition in (train, validation, test):
        if partition.is_suspicious.nunique() != 2:
            raise ValueError("Each time window must contain both synthetic label classes")
    model = build_model().fit(train.loc[:, RAW_FEATURES], train.is_suspicious.astype(int))
    validation_scores = model.predict_proba(validation.loc[:, RAW_FEATURES])[:, 1]
    threshold, _ = choose_threshold(validation.is_suspicious.astype(int), validation_scores)
    scores = model.predict_proba(test.loc[:, RAW_FEATURES])[:, 1]
    print(json.dumps({
        "profile": "behavioral",
        "seed": args.seed,
        "split": {"train": len(train), "validation": len(validation), "test": len(test)},
        "threshold": threshold,
        "test_metrics": binary_metrics(test.is_suspicious.astype(int), scores, threshold),
        "label_semantics": "synthetic probabilistic scenario, not verified fraud",
    }, indent=2))


if __name__ == "__main__":
    main()
