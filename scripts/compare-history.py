"""Compare risk models with and without point-in-time customer history."""
import argparse
import json

import pandas as pd
from sklearn.metrics import average_precision_score

from bankstream.events import generate_transactions
from bankstream_ml.features import RAW_FEATURES
from bankstream_ml.history import HISTORY_FEATURES, history_features
from bankstream_ml.training import binary_metrics, build_model, choose_threshold_at_fpr, chronological_split


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=12000)
    parser.add_argument("--seed", type=int, default=91)
    args = parser.parse_args()
    frame = pd.DataFrame(generate_transactions(args.count, args.seed, profile="history"))
    frame[list(HISTORY_FEATURES)] = history_features(frame, frame)
    train, validation, test = chronological_split(frame)
    models = {}
    for variant in ("behavioral", "history"):
        columns = (*RAW_FEATURES, *HISTORY_FEATURES) if variant == "history" else RAW_FEATURES
        model = build_model(variant).fit(train.loc[:, columns], train.is_suspicious.astype(int))
        scores = model.predict_proba(validation.loc[:, columns])[:, 1]
        models[variant] = (model, columns, choose_threshold_at_fpr(validation.is_suspicious.astype(int), scores),
                           float(average_precision_score(validation.is_suspicious, scores)))
    selected = max(models, key=lambda name: models[name][3])
    results = {}
    for variant, (model, columns, threshold, ap) in models.items():
        scores = model.predict_proba(test.loc[:, columns])[:, 1]
        results[variant] = {"validation_ap": ap, "threshold": threshold,
                            "holdout": binary_metrics(test.is_suspicious.astype(int), scores, threshold)}
    print(json.dumps({"seed": args.seed, "split": [len(train), len(validation), len(test)],
                      "selected": selected, "selection": "validation average precision",
                      "threshold_policy": "validation FPR <= 0.10", "results": results}, indent=2))


if __name__ == "__main__":
    main()
