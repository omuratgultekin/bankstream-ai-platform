from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from bankstream_ml.features import RAW_FEATURES, TransactionFeatureBuilder
from bankstream_ml.training import binary_metrics, chronological_split, choose_threshold


def sample_frame(size=1000):
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    labels = np.arange(size) % 10 == 0
    return pd.DataFrame(
        {
            "transaction_id": [f"tx-{i}" for i in range(size)],
            "event_time": [start + timedelta(seconds=i) for i in range(size)],
            "amount": np.where(labels, 3000.0, 80.0),
            "currency": "GBP",
            "merchant_category": np.where(labels, "online", "grocery"),
            "country": "GB",
            "is_suspicious": labels.astype(int),
        }
    )


def test_temporal_split_is_ordered_disjoint_and_keeps_whole_timestamps():
    train, validation, test = chronological_split(sample_frame())
    assert len(train) == 600
    assert len(validation) == 200
    assert len(test) == 200
    assert train.event_time.max() < validation.event_time.min()
    assert validation.event_time.max() < test.event_time.min()
    assert set(train.transaction_id).isdisjoint(validation.transaction_id)
    assert set(validation.transaction_id).isdisjoint(test.transaction_id)


def test_feature_builder_allow_lists_fields_and_computes_finite_features():
    rows = sample_frame(3).loc[:, RAW_FEATURES]
    features = TransactionFeatureBuilder().fit_transform(rows)
    assert set(features.columns) == {
        "log_amount", "hour_sin", "hour_cos", "weekday_sin", "weekday_cos",
        "currency", "merchant_category", "country",
    }
    assert np.isfinite(features[["log_amount", "hour_sin", "hour_cos", "weekday_sin", "weekday_cos"]]).all().all()


def test_feature_builder_rejects_target_and_scenario_leakage():
    rows = sample_frame(3).loc[:, RAW_FEATURES].assign(is_suspicious=[0, 1, 0], scenario="synthetic")
    with pytest.raises(ValueError, match="Leakage fields"):
        TransactionFeatureBuilder().fit(rows)


def test_validation_threshold_and_binary_metrics():
    y = np.array([0, 0, 0, 1, 1, 1])
    probabilities = np.array([0.1, 0.2, 0.3, 0.7, 0.8, 0.9])
    threshold, validation_f1 = choose_threshold(y, probabilities)
    metrics = binary_metrics(y, probabilities, threshold)
    assert 0.3 < threshold <= 0.7
    assert validation_f1 == 1.0
    assert metrics["precision"] == 1.0
    assert metrics["recall"] == 1.0
    assert metrics["false_positive_rate"] == 0.0


def test_behavioral_features_use_only_available_inputs():
    from bankstream_ml.features import RISK_NUMERIC_FEATURES, RiskFeatureBuilder

    rows = sample_frame(3).loc[:, RAW_FEATURES]
    features = RiskFeatureBuilder().fit_transform(rows)
    assert set(RISK_NUMERIC_FEATURES).issubset(features.columns)
    assert np.isfinite(features.loc[:, list(RISK_NUMERIC_FEATURES)]).all().all()
    with pytest.raises(ValueError, match="Leakage fields"):
        RiskFeatureBuilder().fit(rows.assign(is_suspicious=[0, 1, 0]))


def test_threshold_respects_validation_false_positive_budget():
    from bankstream_ml.training import choose_threshold_at_fpr

    labels = np.array([0, 0, 0, 0, 1, 1])
    scores = np.array([0.1, 0.2, 0.3, 0.8, 0.7, 0.9])
    threshold = choose_threshold_at_fpr(labels, scores, max_fpr=0.0)
    assert not ((scores >= threshold) & (labels == 0)).any()
    assert ((scores >= threshold) & (labels == 1)).any()


def test_history_is_strictly_past_and_currency_scoped():
    from bankstream_ml.history import history_features

    rows = pd.DataFrame([
        {"customer_id": "H1", "event_time": "2025-01-01T00:00:00Z", "amount": 10, "currency": "GBP", "country": "GB"},
        {"customer_id": "H1", "event_time": "2025-01-02T00:00:00Z", "amount": 20, "currency": "GBP", "country": "FR"},
        {"customer_id": "H1", "event_time": "2025-01-02T00:00:00Z", "amount": 30, "currency": "GBP", "country": "GB"},
        {"customer_id": "H1", "event_time": "2025-01-03T00:00:00Z", "amount": 40, "currency": "EUR", "country": "GB"},
    ])
    features = history_features(rows, rows)
    assert features.history_count_7d.tolist() == [0, 1, 1, 0]
    assert features.history_new_country.tolist() == [0, 1, 0, 0]
    assert features.history_count_24h.tolist() == [0, 1, 1, 0]
    assert history_features(rows.iloc[[0]], rows.iloc[1:]).history_count_7d.iloc[0] == 0


def test_model_acceptance_blocks_either_regression():
    from bankstream_ml.training import acceptance_decision

    active = {"precision": .8, "recall": .7}
    assert acceptance_decision(active, active)["accepted"]
    assert acceptance_decision({"precision": .9, "recall": .8}, active)["accepted"]
    assert acceptance_decision({"precision": .9, "recall": .6}, active)["regressions"] == ["recall"]
    assert acceptance_decision({"precision": .7, "recall": .9}, active)["regressions"] == ["precision"]


def test_model_comparison_scores_same_unseen_rows(monkeypatch):
    from bankstream_ml import training

    frame = pd.DataFrame({
        "event_time": pd.date_range("2025-01-01", periods=4, tz="UTC"),
        "is_suspicious": [0, 1, 0, 1],
        "amount": [10, 20, 30, 40],
    })

    class ActiveModel:
        def predict_proba(self, inputs):
            assert inputs.amount.tolist() == [30, 40]
            return np.array([[.9, .1], [.1, .9]])

    monkeypatch.setattr(training.mlflow.sklearn, "load_model", lambda _: ActiveModel())
    active = {"run_id": "active", "model_uri": "test", "threshold": .5,
              "features": ["amount"], "split": {"validation_end": "2025-01-02T00:00:00Z"}}
    report = training.compare_with_active(
        active, {"threshold": .5}, frame, frame, np.array([.9, .9, .1, .4])
    )
    assert report["rows"] == 2
    assert report["active"]["recall"] == 1
    assert report["candidate"]["recall"] == 0
    assert not report["accepted"]
