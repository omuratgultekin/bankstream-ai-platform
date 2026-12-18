import json

import numpy as np

from bankstream_ml.drift import population_stability, reference_distribution
from bankstream_ml.stream_store import heartbeat, open_store, process_batch


class FixedModel:
    def predict_proba(self, frame):
        return np.tile([0.3, 0.7], (len(frame), 1))


def event(tx="t1", amount=50):
    return json.dumps({"transaction_id": tx, "customer_id": "H1", "event_time": "2025-01-01T00:00:00Z",
                       "amount": amount, "currency": "GBP", "merchant_category": "online", "country": "GB"})


def test_stream_persists_before_ack_and_deduplicates(tmp_path):
    db = open_store(tmp_path / "risk.sqlite")
    manifest = {"run_id": "run", "threshold": 0.6, "model_variant": "history"}
    assert process_batch(db, [("t:0:1", event()), ("t:0:2", event())], FixedModel(), manifest) == (1, 0)
    assert process_batch(db, [("t:0:3", event()), ("t:0:4", event(amount=99)), ("t:0:5", b"{")],
                         FixedModel(), manifest) == (0, 2)
    heartbeat(db, "run")
    assert db.execute("SELECT count(*) FROM scores").fetchone()[0] == 1
    assert db.execute("SELECT count(*) FROM rejected").fetchone()[0] == 2
    assert db.execute("SELECT flagged FROM scores").fetchone()[0] == 1
    db.close()


def test_drift_is_zero_for_identical_distributions():
    reference = reference_distribution([0.1, 0.8], [20, 100])
    assert population_stability(reference["risk_score"], reference["risk_score"]) == 0
    assert population_stability(reference["log_amount"], reference["log_amount"]) == 0


def test_stream_history_uses_strict_event_time_within_batch(tmp_path):
    class CaptureModel(FixedModel):
        def predict_proba(self, frame):
            self.frame = frame.copy()
            return super().predict_proba(frame)

    db = open_store(tmp_path / "risk.sqlite")
    model = CaptureModel()
    manifest = {"run_id": "run", "threshold": 0.6, "model_variant": "history"}
    first = json.loads(event("first"))
    second = {**first, "transaction_id": "second", "event_time": "2025-01-02T00:00:00Z"}
    simultaneous = {**second, "transaction_id": "same-time"}
    process_batch(db, [("t:0:1", json.dumps(second)), ("t:0:2", json.dumps(first)),
                       ("t:0:3", json.dumps(simultaneous))], model, manifest)
    assert model.frame.history_count_7d.tolist() == [1, 0, 1]
    db.close()
