"""Compare predeclared models using chronological validation and holdout windows."""
import argparse
import json

import pandas as pd
from sklearn.metrics import average_precision_score

from bankstream.events import generate_transactions
from bankstream_ml.features import RAW_FEATURES
from bankstream_ml.training import (
    binary_metrics, build_model, choose_threshold_at_fpr, chronological_split,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    frame = pd.DataFrame(generate_transactions(args.count, args.seed, profile="behavioral"))
    train, validation, holdout = chronological_split(frame)
    models = {}
    for variant in ("baseline", "behavioral"):
        model = build_model(variant).fit(train.loc[:, RAW_FEATURES], train.is_suspicious.astype(int))
        scores = model.predict_proba(validation.loc[:, RAW_FEATURES])[:, 1]
        threshold = choose_threshold_at_fpr(validation.is_suspicious.astype(int), scores)
        models[variant] = {
            "model": model,
            "threshold": threshold,
            "validation_ap": float(average_precision_score(validation.is_suspicious, scores)),
        }
    selected = max(models, key=lambda name: models[name]["validation_ap"])
    results = {}
    for variant, entry in models.items():
        scores = entry["model"].predict_proba(holdout.loc[:, RAW_FEATURES])[:, 1]
        results[variant] = {
            "validation_ap": entry["validation_ap"],
            "threshold": entry["threshold"],
            "holdout": binary_metrics(holdout.is_suspicious.astype(int), scores, entry["threshold"]),
        }
    print(json.dumps({
        "seed": args.seed,
        "split": [len(train), len(validation), len(holdout)],
        "selection": "highest validation average precision",
        "threshold_policy": "maximum validation recall at FPR <= 0.10",
        "selected": selected,
        "results": results,
    }, indent=2))


if __name__ == "__main__":
    main()
