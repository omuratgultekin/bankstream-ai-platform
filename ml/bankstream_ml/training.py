"""Train and track a reproducible, chronological synthetic-label baseline."""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import tempfile
import time

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_curve,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from trino.dbapi import connect

from bankstream_ml.features import (
    CATEGORICAL_FEATURES,
    NUMERIC_FEATURES,
    RAW_FEATURES,
    RISK_NUMERIC_FEATURES,
    RiskFeatureBuilder,
    HistoryRiskFeatureBuilder,
    TransactionFeatureBuilder,
)

from bankstream_ml.history import HISTORY_FEATURES, history_features
from bankstream_ml.drift import reference_distribution
from bankstream_ml.explain import linear_background

EXPERIMENT_NAME = "bankstream-synthetic-transaction-risk"
MODEL_NAME = "transaction-risk-baseline"
DEFAULT_TRACKING_URI = "http://mlflow:5000"
DEFAULT_MANIFEST = "/mlflow/active/manifest.json"


def chronological_split(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Split unique event timestamps into ordered 60/20/20 train/validation/test windows."""
    if len(frame) < 100:
        raise ValueError(f"Need at least 100 Silver rows for a temporal baseline; got {len(frame)}")
    ordered = frame.sort_values(["event_time", "transaction_id"], kind="stable").reset_index(drop=True)
    event_time = pd.to_datetime(ordered["event_time"], utc=True, errors="raise")
    group_starts = np.flatnonzero(~event_time.duplicated().to_numpy())
    group_ends = np.r_[group_starts[1:], len(ordered)]
    groups = list(zip(group_starts.tolist(), group_ends.tolist(), strict=True))
    train_target = int(len(ordered) * 0.60)
    val_target = int(len(ordered) * 0.80)
    train_end = max(end for _, end in groups if end <= train_target)
    val_end = max(end for _, end in groups if end <= val_target and end > train_end)
    train, validation, test = ordered.iloc[:train_end], ordered.iloc[train_end:val_end], ordered.iloc[val_end:]
    if min(len(train), len(validation), len(test)) < 20:
        raise ValueError("Temporal split produced a partition with fewer than 20 rows")
    if not (
        pd.to_datetime(train.event_time, utc=True).max()
        < pd.to_datetime(validation.event_time, utc=True).min()
        < pd.to_datetime(validation.event_time, utc=True).max()
        < pd.to_datetime(test.event_time, utc=True).min()
    ):
        raise ValueError("Temporal split boundaries overlap or are out of order")
    return train, validation, test


def build_model(variant: str = "baseline") -> Pipeline:
    if variant not in {"baseline", "behavioral", "history"}:
        raise ValueError("Unknown model variant")
    numeric = NUMERIC_FEATURES if variant == "baseline" else (*NUMERIC_FEATURES, *RISK_NUMERIC_FEATURES)
    if variant == "history":
        numeric = (*numeric, *HISTORY_FEATURES)
    preprocessor = ColumnTransformer(
        [
            ("numeric", StandardScaler(), list(numeric)),
            ("categorical", OneHotEncoder(handle_unknown="ignore"), list(CATEGORICAL_FEATURES)),
        ],
        remainder="drop",
    )
    return Pipeline(
        [
            ("features", HistoryRiskFeatureBuilder() if variant == "history" else RiskFeatureBuilder() if variant == "behavioral" else TransactionFeatureBuilder()),
            ("preprocessor", preprocessor),
            ("classifier", LogisticRegression(max_iter=1000, class_weight="balanced", random_state=42)),
        ]
    )


def choose_threshold(y_true, probabilities) -> tuple[float, float]:
    precision, recall, thresholds = precision_recall_curve(y_true, probabilities)
    if len(thresholds) == 0:
        raise ValueError("Validation partition must contain both label classes")
    f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(precision[:-1] + recall[:-1], 1e-12)
    best = int(np.argmax(f1))
    return float(thresholds[best]), float(f1[best])


def choose_threshold_at_fpr(y_true, probabilities, max_fpr: float = 0.10) -> float:
    """Select maximum validation recall under a false-positive budget."""
    if not 0 <= max_fpr <= 1 or len(np.unique(y_true)) != 2:
        raise ValueError("A valid FPR budget and both label classes are required")
    fpr, recall, thresholds = roc_curve(y_true, probabilities, drop_intermediate=False)
    eligible = np.flatnonzero(fpr <= max_fpr)
    best = eligible[np.argmax(recall[eligible])]
    threshold = float(thresholds[best])
    return threshold if np.isfinite(threshold) else float(np.nextafter(np.max(probabilities), np.inf))


def binary_metrics(y_true, probabilities, threshold) -> dict[str, float]:
    y = np.asarray(y_true, dtype=int)
    predicted = np.asarray(probabilities) >= threshold
    negatives = int((y == 0).sum())
    if not (y == 1).any() or negatives == 0:
        raise ValueError("Evaluation partition must include both synthetic label classes")
    false_positives = int(((y == 0) & predicted).sum())
    return {
        "precision": float(precision_score(y, predicted, zero_division=0)),
        "recall": float(recall_score(y, predicted, zero_division=0)),
        "pr_auc_average_precision": float(average_precision_score(y, probabilities)),
        "false_positive_rate": false_positives / negatives,
        "f1": float(f1_score(y, predicted, zero_division=0)),
    }


def read_silver() -> pd.DataFrame:
    connection = connect(
        host=os.getenv("TRINO_HOST", "trino"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "bankstream-m4-trainer"),
        catalog="iceberg",
        schema="silver",
    )
    try:
        cursor = connection.cursor()
        cursor.execute(
            "SELECT transaction_id, customer_id, event_time, amount, currency, merchant_category, country, "
            "is_suspicious FROM iceberg.silver.transactions "
            "ORDER BY event_time, transaction_id"
        )
        columns = [column[0] for column in cursor.description]
        rows = cursor.fetchall()
        return pd.DataFrame(rows, columns=columns)
    finally:
        connection.close()


def acceptance_decision(candidate, incumbent):
    regressions = [metric for metric in ("precision", "recall")
                   if candidate[metric] < incumbent[metric]]
    return {"accepted": not regressions, "regressions": regressions}


def compare_with_active(active, candidate, frame, test_frame, test_scores):
    # Neither model may train or select a threshold on evaluation rows.
    eligible = test_frame.event_time > pd.Timestamp(active["split"]["validation_end"])
    evaluation = test_frame.loc[eligible].reset_index(drop=True)
    labels = evaluation.is_suspicious.to_numpy()
    report = {"active_run_id": active["run_id"], "rows": len(evaluation)}
    if np.unique(labels).size != 2:
        return {**report, "accepted": False, "reason": "Shared evaluation window needs both labels"}
    features = active["features"]
    if set(features).intersection(HISTORY_FEATURES) and not set(HISTORY_FEATURES).issubset(evaluation.columns):
        evaluation[list(HISTORY_FEATURES)] = history_features(evaluation, frame)
    incumbent = mlflow.sklearn.load_model(active["model_uri"])
    active_scores = incumbent.predict_proba(evaluation.loc[:, features])[:, 1]
    metrics = {
        "candidate": binary_metrics(labels, test_scores[eligible.to_numpy()], candidate["threshold"]),
        "active": binary_metrics(labels, active_scores, active["threshold"]),
    }
    return {**report, **metrics, **acceptance_decision(metrics["candidate"], metrics["active"]),
            "start": evaluation.event_time.min().isoformat(),
            "end": evaluation.event_time.max().isoformat()}


def write_json_atomic(path, value):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as temporary:
        json.dump(value, temporary, indent=2)
        temporary.write("\n")
    os.replace(temporary.name, path)


def train(frame: pd.DataFrame | None = None, manifest_path: str | None = None) -> dict:
    frame = read_silver() if frame is None else frame.copy()
    variant = os.getenv("BANKSTREAM_MODEL_VARIANT", "baseline")
    since = os.getenv("BANKSTREAM_TRAIN_SINCE")
    if since:
        frame = frame[pd.to_datetime(frame.event_time, utc=True) >= pd.to_datetime(since, utc=True)].copy()
    prefix = os.getenv("BANKSTREAM_CUSTOMER_PREFIX")
    if prefix:
        frame = frame[frame.customer_id.astype(str).str.startswith(prefix)].copy()
    frame = frame.reset_index(drop=True)
    manifest_path = manifest_path or os.getenv("M4_MODEL_MANIFEST", DEFAULT_MANIFEST)
    required = {"transaction_id", "event_time", "amount", "currency", "merchant_category", "country", "is_suspicious"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"Silver source lacks required columns: {sorted(missing)}")
    if frame.transaction_id.isna().any() or frame.transaction_id.duplicated().any():
        raise ValueError("Silver transaction IDs must be non-null and unique")
    frame["event_time"] = pd.to_datetime(frame.event_time, utc=True, errors="raise")
    frame["is_suspicious"] = frame.is_suspicious.astype(int)
    if set(frame.is_suspicious.unique()) - {0, 1}:
        raise ValueError("Silver labels must be binary")
    if frame.is_suspicious.nunique() != 2:
        raise ValueError("Silver data must contain both synthetic label classes")

    model_inputs = RAW_FEATURES
    if variant == "history":
        if "customer_id" not in frame or frame.customer_id.isna().any():
            raise ValueError("History training requires non-null customer IDs")
        frame[list(HISTORY_FEATURES)] = history_features(frame, frame)
        model_inputs = (*RAW_FEATURES, *HISTORY_FEATURES)
    train_frame, validation_frame, test_frame = chronological_split(frame)
    X_train = train_frame.loc[:, model_inputs]
    X_validation = validation_frame.loc[:, model_inputs]
    X_test = test_frame.loc[:, model_inputs]
    y_train = train_frame.is_suspicious.to_numpy()
    y_validation = validation_frame.is_suspicious.to_numpy()
    y_test = test_frame.is_suspicious.to_numpy()
    if np.unique(y_validation).size != 2 or np.unique(y_test).size != 2:
        raise ValueError("Validation and test windows must each contain both label classes")

    model = build_model(variant).fit(X_train, y_train)
    validation_scores = model.predict_proba(X_validation)[:, 1]
    if variant in {"behavioral", "history"}:
        threshold = choose_threshold_at_fpr(y_validation, validation_scores)
        validation_f1 = float(f1_score(y_validation, validation_scores >= threshold))
    else:
        threshold, validation_f1 = choose_threshold(y_validation, validation_scores)
    test_scores = model.predict_proba(X_test)[:, 1]
    test_metrics = binary_metrics(y_test, test_scores, threshold)
    latency_samples = []
    single = X_test.iloc[[0]]
    for _ in range(100):
        started = time.perf_counter()
        model.predict_proba(single)
        latency_samples.append((time.perf_counter() - started) * 1000)
    latency = {
        "mean_ms": float(np.mean(latency_samples)),
        "p95_ms": float(np.percentile(latency_samples, 95)),
    }

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", DEFAULT_TRACKING_URI))
    mlflow.set_experiment(EXPERIMENT_NAME)
    signature = infer_signature(X_train.iloc[:5], model.predict_proba(X_train.iloc[:5])[:, 1])
    with mlflow.start_run(run_name=f"logistic-regression-temporal-{variant}") as run:
        mlflow.log_params(
            {
                "model_family": "LogisticRegression",
                "regularization_C": 1.0,
                "class_weight": "balanced",
                "time_split": "60/20/20 chronological by event_time",
                "threshold_selection": "maximum recall at validation FPR <= 0.10" if variant != "baseline" else "maximum validation F1",
                "model_variant": variant,
                "customer_prefix": prefix or "all",
                "train_since": since or "all Silver",
                "feature_fields": ",".join(model_inputs),
                "excluded_fields": "transaction_id,customer_id,scenario,is_suspicious",
                "label_semantics": "generator-defined synthetic scenario flag",
                "source_table": "iceberg.silver.transactions",
            }
        )
        mlflow.log_metrics(
            {
                "train_rows": len(train_frame),
                "validation_rows": len(validation_frame),
                "test_rows": len(test_frame),
                "train_positive_rate": float(y_train.mean()),
                "validation_positive_rate": float(y_validation.mean()),
                "test_positive_rate": float(y_test.mean()),
                "validation_threshold": threshold,
                "validation_f1_at_threshold": validation_f1,
                **{f"test_{name}": value for name, value in test_metrics.items()},
                "single_row_inference_mean_ms": latency["mean_ms"],
                "single_row_inference_p95_ms": latency["p95_ms"],
            }
        )
        model_info = mlflow.sklearn.log_model(
            sk_model=model,
            name=MODEL_NAME,
            signature=signature,
            skops_trusted_types=["bankstream_ml.features.TransactionFeatureBuilder", "bankstream_ml.features.RiskFeatureBuilder", "bankstream_ml.features.HistoryRiskFeatureBuilder"],
        )
        run_id = run.info.run_id
        manifest = {
            "model_uri": model_info.model_uri,
            "run_id": run_id,
            "experiment_name": EXPERIMENT_NAME,
            "model_family": "LogisticRegression",
            "model_variant": variant,
            "train_since": since,
            "threshold_policy": "validation FPR <= 0.10" if variant != "baseline" else "maximum validation F1",
            "threshold": threshold,
            "features": list(model_inputs),
            "drift_reference": reference_distribution(validation_scores, X_validation.amount.to_numpy()),
            "explainability": linear_background(model, X_train),
            "customer_prefix": prefix,
            "excluded_fields": ["transaction_id", "customer_id", "scenario", "is_suspicious"],
            "label_semantics": "synthetic generator scenario; not verified fraud",
            "split": {
                "train_rows": len(train_frame),
                "validation_rows": len(validation_frame),
                "test_rows": len(test_frame),
                "train_start": train_frame.event_time.min().isoformat(),
                "train_end": train_frame.event_time.max().isoformat(),
                "validation_start": validation_frame.event_time.min().isoformat(),
                "validation_end": validation_frame.event_time.max().isoformat(),
                "test_start": test_frame.event_time.min().isoformat(),
                "test_end": test_frame.event_time.max().isoformat(),
            },
            "validation_f1": validation_f1,
            "test_metrics": test_metrics,
            "latency": latency,
        }
        path = Path(manifest_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if path.exists():
                active = json.loads(path.read_text())
                decision = compare_with_active(active, manifest, frame, test_frame, test_scores)
            else:
                decision = {"accepted": True, "reason": "Initial model"}
            manifest["acceptance"] = decision
            mlflow.log_dict(decision, "model-acceptance.json")
            write_json_atomic(path.with_name(path.stem + "-candidate.json"), manifest)
            if decision["accepted"]:
                write_json_atomic(path, manifest)
    print("MODEL_ACCEPTANCE " + json.dumps(decision, sort_keys=True), flush=True)
    print("M4_TRAIN_RESULT " + json.dumps(manifest, sort_keys=True), flush=True)
    return manifest


if __name__ == "__main__":
    train()
