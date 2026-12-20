import numpy as np
import pandas as pd

from bankstream_ml.explain import explain_linear, linear_background
from bankstream_ml.security import matches_secret
from bankstream_ml.training import build_model


def test_linear_explanations_add_up_to_log_odds():
    rows = pd.DataFrame({
        "event_time": pd.date_range("2025-01-01", periods=20, freq="h", tz="UTC"),
        "amount": np.arange(1, 21) * 20.0, "currency": "GBP",
        "merchant_category": ["online", "grocery"] * 10, "country": "GB",
    })
    model = build_model("behavioral").fit(rows, np.arange(20) % 2)
    background = linear_background(model, rows)
    explanations = explain_linear(model, rows.iloc[:3], background)
    for result, expected in zip(explanations, model.decision_function(rows.iloc[:3]), strict=True):
        total = result["baseline_log_odds"] + result["other_log_odds"]
        total += sum(item["log_odds"] for item in result["contributions"])
        assert np.isclose(total, expected)


def test_secret_comparison_requires_configured_token():
    assert matches_secret("secret", "secret")
    assert not matches_secret("", "")
    assert not matches_secret("wrong", "secret")
