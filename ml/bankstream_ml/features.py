"""Leakage-conscious feature construction for the synthetic demo model."""

import numpy as np
import pandas as pd
from bankstream_ml.history import HISTORY_FEATURES
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.utils.validation import check_is_fitted

RAW_FEATURES = ("event_time", "amount", "currency", "merchant_category", "country")
NUMERIC_FEATURES = ("log_amount", "hour_sin", "hour_cos", "weekday_sin", "weekday_cos")
CATEGORICAL_FEATURES = ("currency", "merchant_category", "country")
FORBIDDEN_FIELDS = frozenset(
    {"transaction_id", "customer_id", "scenario", "is_suspicious", "label", "target"}
)
RISK_NUMERIC_FEATURES = ("high_amount", "overnight", "online", "cross_border", "overnight_online")


class TransactionFeatureBuilder(BaseEstimator, TransformerMixin):
    """Transform allow-listed raw fields; never use identifiers or target labels."""

    def fit(self, X, y=None):
        columns = set(X.columns)
        forbidden = columns & FORBIDDEN_FIELDS
        if forbidden:
            raise ValueError(f"Leakage fields are not allowed as features: {sorted(forbidden)}")
        missing = set(RAW_FEATURES) - columns
        if missing:
            raise ValueError(f"Missing raw feature columns: {sorted(missing)}")
        self.feature_names_in_ = np.asarray(RAW_FEATURES, dtype=object)
        self.n_features_in_ = len(RAW_FEATURES)
        return self

    def transform(self, X):
        check_is_fitted(self, "feature_names_in_")
        frame = pd.DataFrame(X).copy()
        forbidden = set(frame.columns) & FORBIDDEN_FIELDS
        if forbidden:
            raise ValueError(f"Leakage fields are not allowed as features: {sorted(forbidden)}")
        missing = set(RAW_FEATURES) - set(frame.columns)
        if missing:
            raise ValueError(f"Missing raw feature columns: {sorted(missing)}")

        timestamp = pd.to_datetime(frame["event_time"], utc=True, errors="raise")
        hour = timestamp.dt.hour + timestamp.dt.minute / 60.0
        weekday = timestamp.dt.day_of_week
        amount = pd.to_numeric(frame["amount"], errors="raise")
        if (amount < 0).any() or not np.isfinite(amount.to_numpy()).all():
            raise ValueError("amount must contain finite, non-negative values")

        result = pd.DataFrame(index=frame.index)
        result["log_amount"] = np.log1p(amount)
        result["hour_sin"] = np.sin(2 * np.pi * hour / 24.0)
        result["hour_cos"] = np.cos(2 * np.pi * hour / 24.0)
        result["weekday_sin"] = np.sin(2 * np.pi * weekday / 7.0)
        result["weekday_cos"] = np.cos(2 * np.pi * weekday / 7.0)
        for column in CATEGORICAL_FEATURES:
            result[column] = frame[column].astype("string").fillna("unknown").str.lower()
        return result.loc[:, [*NUMERIC_FEATURES, *CATEGORICAL_FEATURES]]

    def get_feature_names_out(self, input_features=None):
        check_is_fitted(self, "feature_names_in_")
        return np.asarray([*NUMERIC_FEATURES, *CATEGORICAL_FEATURES], dtype=object)


class RiskFeatureBuilder(TransactionFeatureBuilder):
    """Add interpretable nonlinear signals available at scoring time."""

    def transform(self, X):
        result = super().transform(X)
        timestamp = pd.to_datetime(X["event_time"], utc=True, errors="raise")
        result["high_amount"] = (pd.to_numeric(X["amount"]) > 500).astype(float)
        result["overnight"] = (timestamp.dt.hour < 5).astype(float)
        result["online"] = (result["merchant_category"] == "online").astype(float)
        result["cross_border"] = (result["country"] != "gb").astype(float)
        result["overnight_online"] = result["overnight"] * result["online"]
        return result

    def get_feature_names_out(self, input_features=None):
        return np.asarray([*NUMERIC_FEATURES, *CATEGORICAL_FEATURES, *RISK_NUMERIC_FEATURES], dtype=object)


class HistoryRiskFeatureBuilder(RiskFeatureBuilder):
    """Consume point-in-time aggregates prepared by the shared history module."""

    def fit(self, X, y=None):
        missing = set(HISTORY_FEATURES) - set(X.columns)
        if missing:
            raise ValueError(f"Missing history features: {sorted(missing)}")
        return super().fit(X, y)

    def transform(self, X):
        result = super().transform(X)
        for column in HISTORY_FEATURES:
            result[column] = pd.to_numeric(X[column], errors="raise").astype(float)
        if not np.isfinite(result.loc[:, list(HISTORY_FEATURES)].to_numpy()).all():
            raise ValueError("History features must be finite")
        return result

    def get_feature_names_out(self, input_features=None):
        return np.asarray([*super().get_feature_names_out(), *HISTORY_FEATURES], dtype=object)
