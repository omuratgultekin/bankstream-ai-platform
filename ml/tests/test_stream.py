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


def test_worker_crash_after_storage_before_offset_commit(tmp_path):
    import os
    import subprocess
    import sys
    from pathlib import Path

    database = tmp_path / "risk.sqlite"
    child = """
import json, os, sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from bankstream_ml import stream_worker
from test_stream import FixedModel, event

database, mode = sys.argv[1:]
checkpoint = Path(database + ".offset")
manifest = Path(database + ".json")
manifest.write_text(json.dumps({"run_id": "run", "threshold": 0.6, "model_uri": "unused"}))
os.environ.update(M4_MODEL_MANIFEST=str(manifest), BANKSTREAM_STREAM_DB=database)

class Consumer:
    def poll(self, **kwargs):
        assert not checkpoint.exists()
        return {0: [SimpleNamespace(topic="t", partition=0, offset=1, value=event())]}

    def commit(self):
        if mode == "crash":
            os._exit(86)
        checkpoint.write_text("2")
        stream_worker.running = False

    def close(self):
        pass

with patch.object(stream_worker, "KafkaConsumer", return_value=Consumer()), \
     patch.object(stream_worker.mlflow.sklearn, "load_model", return_value=FixedModel()):
    stream_worker.main()
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(Path(__file__).parent), env.get("PYTHONPATH")])
    )
    command = [sys.executable, "-c", child, str(database)]
    assert subprocess.run([*command, "crash"], env=env, timeout=30).returncode == 86
    assert not database.with_suffix(".sqlite.offset").exists()
    with open_store(database) as db:
        before = tuple(db.execute("SELECT transaction_id, scored_at FROM scores").fetchone())
    replay = subprocess.run([*command, "replay"], env=env, timeout=30, capture_output=True, text=True)
    assert replay.returncode == 0, replay.stderr
    assert "STREAM_BATCH scored=0 rejected=0" in replay.stdout
    assert database.with_suffix(".sqlite.offset").read_text() == "2"
    with open_store(database) as db:
        assert [tuple(row) for row in db.execute("SELECT transaction_id, scored_at FROM scores")] == [before]
