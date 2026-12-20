"""Durable local scoring state for the Kafka demo consumer."""
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from bankstream_ml.features import RAW_FEATURES
from bankstream_ml.history import HISTORY_FEATURES, history_features
from bankstream_ml.explain import explain_linear

EVENT_FIELDS = ("transaction_id", "customer_id", *RAW_FEATURES)
CATEGORIES = {"grocery", "travel", "fuel", "online", "utilities"}
COUNTRIES = {"GB", "IE", "FR", "DE"}


def open_store(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS scores (
          transaction_id TEXT PRIMARY KEY, payload_hash TEXT NOT NULL,
          customer_id TEXT NOT NULL, currency TEXT NOT NULL, event_ns INTEGER NOT NULL,
          event_time TEXT NOT NULL, amount REAL NOT NULL, merchant_category TEXT NOT NULL,
          country TEXT NOT NULL, risk_score REAL NOT NULL, flagged INTEGER NOT NULL,
          model_run_id TEXT NOT NULL, scored_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS score_history ON scores(customer_id, currency, event_ns);
        CREATE INDEX IF NOT EXISTS score_recent ON scores(model_run_id, scored_at);
        CREATE TABLE IF NOT EXISTS rejected (
          source TEXT PRIMARY KEY, reason TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS review_audit (
          id INTEGER PRIMARY KEY AUTOINCREMENT, transaction_id TEXT NOT NULL,
          status TEXT NOT NULL, reviewer TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS review_latest ON review_audit(transaction_id, id);
        CREATE TABLE IF NOT EXISTS heartbeat (
          id INTEGER PRIMARY KEY CHECK(id=1), updated_at TEXT NOT NULL, model_run_id TEXT NOT NULL
        );
    """)
    if "explanation_json" not in {row[1] for row in db.execute("PRAGMA table_info(scores)")}:
        db.execute("ALTER TABLE scores ADD COLUMN explanation_json TEXT")
        db.commit()
    return db


def normalize(payload):
    event = json.loads(payload)
    if not isinstance(event, dict):
        raise ValueError("expected an object")
    for key in ("transaction_id", "customer_id"):
        if not isinstance(event.get(key), str) or not event[key] or len(event[key]) > 128:
            raise ValueError(f"invalid {key}")
    if event.get("merchant_category") not in CATEGORIES or event.get("country") not in COUNTRIES:
        raise ValueError("unsupported category or country")
    if not isinstance(event.get("currency"), str) or len(event["currency"]) != 3:
        raise ValueError("invalid currency")
    amount = float(event["amount"])
    if not np.isfinite(amount) or not 0 < amount <= 1_000_000:
        raise ValueError("invalid amount")
    timestamp = pd.to_datetime(event["event_time"], utc=True, errors="raise")
    if pd.isna(timestamp):
        raise ValueError("invalid event_time")
    canonical = json.dumps(event, sort_keys=True, separators=(",", ":"), allow_nan=False)
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    return {
        "transaction_id": event["transaction_id"], "customer_id": event["customer_id"],
        "event_time": timestamp.isoformat(), "event_ns": timestamp.value, "amount": amount,
        "currency": event["currency"].upper(), "merchant_category": event["merchant_category"],
        "country": event["country"],
    }, digest


def heartbeat(db, run_id):
    with db:
        db.execute("INSERT OR REPLACE INTO heartbeat VALUES (1, ?, ?)",
                   (datetime.now(timezone.utc).isoformat(), run_id))


def process_batch(db, records, model, manifest):
    """Commit scores and rejection records together before Kafka offsets are acknowledged."""
    pending, seen, rejects = [], {}, []
    for source, payload in records:
        try:
            event, digest = normalize(payload)
            tx = event["transaction_id"]
            existing = db.execute("SELECT payload_hash FROM scores WHERE transaction_id=?", (tx,)).fetchone()
            previous = seen.get(tx) or (existing[0] if existing else None)
            if previous:
                if previous != digest:
                    rejects.append((source, "conflicting transaction_id"))
                continue
            seen[tx] = digest
            pending.append((event, digest))
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            rejects.append((source, str(error)[:200]))

    if pending:
        frame = pd.DataFrame([event for event, _ in pending])
        inputs = frame.loc[:, list(RAW_FEATURES)]
        if manifest.get("model_variant") == "history":
            ids = frame.customer_id.unique().tolist()
            placeholders = ",".join("?" for _ in ids)
            start = int(frame.event_ns.min()) - 7 * 86400 * 10**9
            end = int(frame.event_ns.max())
            rows = db.execute(
                f"SELECT customer_id, event_time, amount, currency, country FROM scores "
                f"WHERE customer_id IN ({placeholders}) AND event_ns >= ? AND event_ns < ?",
                (*ids, start, end),
            ).fetchall()
            history = pd.concat([pd.DataFrame([dict(row) for row in rows]),
                                 frame.loc[:, ["customer_id", "event_time", "amount", "currency", "country"]]],
                                ignore_index=True)
            aggregates = history_features(frame, history)
            inputs = pd.concat([inputs, aggregates.loc[:, list(HISTORY_FEATURES)]], axis=1)
        probabilities = model.predict_proba(inputs)[:, 1]
        if not np.isfinite(probabilities).all():
            raise ValueError("Model produced non-finite scores")
    else:
        probabilities = []

    explanations = {}
    if pending and manifest.get("explainability"):
        flagged_indices = np.flatnonzero(np.asarray(probabilities) >= manifest["threshold"])
        if len(flagged_indices):
            values = explain_linear(model, inputs.iloc[flagged_indices], manifest["explainability"])
            explanations = dict(zip(flagged_indices.tolist(), values, strict=True))

    now = datetime.now(timezone.utc).isoformat()
    with db:
        db.executemany("INSERT OR REPLACE INTO rejected VALUES (?, ?)", rejects)
        for index, ((event, digest), probability) in enumerate(zip(pending, probabilities, strict=True)):
            db.execute(
                "INSERT INTO scores (transaction_id,payload_hash,customer_id,currency,event_ns,event_time,"
                "amount,merchant_category,country,risk_score,flagged,model_run_id,scored_at,explanation_json) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (event["transaction_id"], digest, event["customer_id"], event["currency"],
                 event["event_ns"], event["event_time"], event["amount"], event["merchant_category"],
                 event["country"], float(probability), int(probability >= manifest["threshold"]),
                 manifest["run_id"], now, json.dumps(explanations[index]) if index in explanations else None),
            )
    return len(pending), len(rejects)
