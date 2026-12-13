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
