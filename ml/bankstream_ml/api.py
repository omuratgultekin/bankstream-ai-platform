"""FastAPI endpoint for the locally tracked synthetic transaction baseline."""

import json
import os
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import mlflow
import mlflow.sklearn
import pandas as pd
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field
from trino.dbapi import connect
from bankstream_ml.features import RAW_FEATURES
from bankstream_ml.history import HISTORY_FEATURES, history_features
from bankstream_ml.drift import population_stability, reference_distribution
from bankstream_ml.explain import explain_linear
from bankstream_ml.security import authorize_request, authorize_reviewer
from bankstream_ml.metrics import record_request, render_metrics

MANIFEST_PATH = Path(os.getenv("M4_MODEL_MANIFEST", "/mlflow/active/manifest.json"))
TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
STATIC_DIR = Path(__file__).parent / "static"
TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
TRINO_USER = os.getenv("TRINO_USER", "bankstream-dashboard")
STREAM_DB = os.getenv("BANKSTREAM_STREAM_DB", "/stream-state/risk.sqlite")
app = FastAPI(
    title="BankStream Synthetic Transaction Scoring API",
    version="1.0.0",
    description=(
        "Local portfolio baseline for synthetic scenario labels. Scores are not verified "
        "fraud findings, financial advice, or a production banking decision."
    ),
)
app.mount("/assets", StaticFiles(directory=STATIC_DIR), name="dashboard-assets")

@app.middleware("http")
async def access_and_metrics(request: Request, call_next):
    started = time.perf_counter()
    status = 500
    try:
        try:
            authorize_request(request)
        except HTTPException as error:
            status = error.status_code
            return JSONResponse({"detail": error.detail}, status_code=status, headers=error.headers)
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        record_request(status, time.perf_counter() - started)


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(render_metrics(STREAM_DB), media_type="text/plain; version=0.0.4")



def query_silver(sql: str) -> list[dict]:
    """Run a read-only dashboard query against the curated Iceberg Silver table."""
    connection = None
    try:
        connection = connect(
            host=TRINO_HOST,
            port=TRINO_PORT,
            user=TRINO_USER,
            catalog="iceberg",
            schema="silver",
        )
        cursor = connection.cursor()
        cursor.execute(sql)
        columns = [column[0] for column in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail="Curated analytics are unavailable. Check Trino and the Silver table.",
        ) from error
    finally:
        if connection is not None:
            connection.close()


@app.get("/", include_in_schema=False)
def dashboard() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


class TransactionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_time: datetime
    customer_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,64}$")
    amount: float = Field(gt=0, le=1_000_000)
    currency: str = Field(min_length=3, max_length=3)
    merchant_category: Literal["grocery", "travel", "fuel", "online", "utilities"]
    country: Literal["GB", "IE", "FR", "DE"]


def scoring_frame(rows: list[dict]) -> pd.DataFrame:
    """Resolve history only for models trained with point-in-time aggregates."""
    frame = pd.DataFrame(rows)
    if app.state.manifest.get("model_variant") != "history":
        return frame.loc[:, list(RAW_FEATURES)]
    if "customer_id" not in frame or frame.customer_id.isna().any() or (frame.customer_id == "").any():
        raise HTTPException(status_code=422, detail="customer_id is required for the history model")
    times = pd.to_datetime(frame.event_time, utc=True, format="mixed")
    start = (times.min() - pd.Timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S.%f")
    end = times.max().strftime("%Y-%m-%d %H:%M:%S.%f")
    ids = ",".join("'" + str(value).replace("'", "''") + "'" for value in frame.customer_id.unique())
    history = query_silver(
        "SELECT customer_id, event_time, amount, currency, country FROM iceberg.silver.transactions "
        f"WHERE customer_id IN ({ids}) AND event_time >= TIMESTAMP '{start}' "
        f"AND event_time < TIMESTAMP '{end}'"
    )
    aggregates = history_features(frame, pd.DataFrame(history, columns=["customer_id", "event_time", "amount", "currency", "country"]))
    return pd.concat([frame.loc[:, list(RAW_FEATURES)], aggregates], axis=1)


class ScoreResponse(BaseModel):
    risk_score: float
    threshold: float
    flagged_by_model: bool
    model_family: str
    model_run_id: str
    label_semantics: str


@app.on_event("startup")
def load_model() -> None:
    if not MANIFEST_PATH.is_file():
        raise RuntimeError("No trained model manifest found; run the M4 training workflow first")
    manifest = json.loads(MANIFEST_PATH.read_text())
    mlflow.set_tracking_uri(TRACKING_URI)
    model = mlflow.sklearn.load_model(manifest["model_uri"])
    app.state.manifest = manifest
    app.state.model = model


@app.get("/health")
def health() -> dict:
    if not hasattr(app.state, "model"):
        raise HTTPException(status_code=503, detail="Model is not loaded")
    return {"status": "ok", "model_run_id": app.state.manifest["run_id"]}


@app.get("/model-info")
def model_info() -> dict:
    if not hasattr(app.state, "manifest"):
        raise HTTPException(status_code=503, detail="Model is not loaded")
    return app.state.manifest


@app.get("/dashboard/summary")
def dashboard_summary() -> dict:
    """Return transaction totals and simple quality checks for the demo UI."""
    rows = query_silver(
        "SELECT count(*) AS transaction_count, "
        "count(DISTINCT transaction_id) AS unique_transaction_count, "
        "count(DISTINCT currency) AS currency_count, "
        "coalesce(sum(CASE WHEN is_suspicious THEN 1 ELSE 0 END), 0) AS scenario_flag_count, "
        "coalesce(sum(CASE WHEN amount IS NULL OR amount < 0 THEN 1 ELSE 0 END), 0) AS invalid_amount_count, "
        "coalesce(sum(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END), 0) AS missing_id_count, "
        "coalesce(sum(CASE WHEN event_time IS NULL OR currency IS NULL OR country IS NULL "
        "OR merchant_category IS NULL OR is_suspicious IS NULL THEN 1 ELSE 0 END), 0) "
        "AS missing_dimension_count, "
        "max(event_time) AS latest_event_time "
        "FROM iceberg.silver.transactions"
    )
    return rows[0]


@app.get("/dashboard/analytics")
def dashboard_analytics() -> dict:
    """Return small aggregate series for the data-engineering overview charts."""
    return {
        "daily": query_silver(
            "SELECT CAST(event_time AS date) AS event_date, count(*) AS transaction_count, "
            "coalesce(sum(CASE WHEN is_suspicious THEN 1 ELSE 0 END), 0) AS scenario_flag_count "
            "FROM iceberg.silver.transactions GROUP BY CAST(event_time AS date) ORDER BY event_date"
        ),
        "countries": query_silver(
            "SELECT country, count(*) AS transaction_count FROM iceberg.silver.transactions "
            "GROUP BY country ORDER BY transaction_count DESC"
        ),
        "categories": query_silver(
            "SELECT merchant_category, count(*) AS transaction_count "
            "FROM iceberg.silver.transactions GROUP BY merchant_category "
            "ORDER BY transaction_count DESC"
        ),
        "currencies": query_silver(
            "SELECT currency, count(*) AS transaction_count, sum(amount) AS total_amount "
            "FROM iceberg.silver.transactions GROUP BY currency ORDER BY currency"
        ),
    }


@app.get("/dashboard/transactions")
def dashboard_transactions(
    limit: int = Query(default=60, ge=1, le=200),
    scenario_flagged: bool = False,
) -> dict:
    """List recent demo transactions, optionally limited to generator scenario flags."""
    flagged_filter = "WHERE is_suspicious = true " if scenario_flagged else ""
    rows = query_silver(
        "SELECT transaction_id, customer_id, event_time, amount, currency, merchant_category, country, "
        "scenario, is_suspicious FROM iceberg.silver.transactions "
        f"{flagged_filter}ORDER BY event_time DESC, transaction_id LIMIT {limit}"
    )
    return {"items": rows, "count": len(rows)}


@app.get("/dashboard/risk-review")
def risk_review(
    limit: int = Query(default=100, ge=1, le=200),
    flagged_only: bool = False,
) -> dict:
    """Score a bounded recent Silver sample using the currently loaded model."""
    if not hasattr(app.state, "model"):
        raise HTTPException(status_code=503, detail="Model is not loaded")
    rows = query_silver(
        "SELECT transaction_id, customer_id, event_time, amount, currency, merchant_category, country, "
        "is_suspicious FROM iceberg.silver.transactions "
        f"ORDER BY event_time DESC, transaction_id LIMIT {limit}"
    )
    manifest = app.state.manifest
    threshold = float(manifest["threshold"])
    if rows:
        frame = scoring_frame(rows)
        try:
            scores = app.state.model.predict_proba(frame)[:, 1]
        except (TypeError, ValueError) as error:
            raise HTTPException(status_code=503, detail="Unable to score Silver sample") from error
        for row, probability in zip(rows, scores, strict=True):
            row["risk_score"] = float(probability)
            row["flagged_by_model"] = bool(probability >= threshold)
    flagged_count = sum(row["flagged_by_model"] for row in rows)
    items = [row for row in rows if row["flagged_by_model"]] if flagged_only else rows
    return {
        "items": sorted(items, key=lambda row: row["risk_score"], reverse=True),
        "sample_count": len(rows),
        "flagged_count": flagged_count,
        "threshold": threshold,
        "model_run_id": manifest["run_id"],
    }


def stream_snapshot(limit: int) -> dict:
    """Read the active model's durable stream scores without creating a database."""
    if not Path(STREAM_DB).is_file():
        return {"available": False, "items": [], "heartbeat": None}
    run_id = app.state.manifest["run_id"]
    try:
        with closing(sqlite3.connect(f"file:{STREAM_DB}?mode=ro", uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            heartbeat = db.execute("SELECT * FROM heartbeat WHERE id=1").fetchone()
            rows = db.execute(
                "SELECT transaction_id, customer_id, event_time, amount, currency, merchant_category, "
                "country, risk_score, flagged, scored_at FROM scores WHERE model_run_id=? "
                "ORDER BY scored_at DESC, event_ns DESC LIMIT ?", (run_id, limit),
            ).fetchall()
        return {"available": True, "items": [dict(row) for row in rows],
                "heartbeat": dict(heartbeat) if heartbeat else None}
    except sqlite3.Error as error:
        raise HTTPException(status_code=503, detail="Stream state is temporarily unavailable") from error


@app.get("/stream/alerts")
def stream_alerts(limit: int = Query(default=100, ge=1, le=1000)) -> dict:
    snapshot = stream_snapshot(limit)
    heartbeat = snapshot["heartbeat"]
    fresh = bool(heartbeat and heartbeat["model_run_id"] == app.state.manifest["run_id"] and
                 (datetime.now(timezone.utc) - datetime.fromisoformat(heartbeat["updated_at"])).total_seconds() < 30)
    return {**snapshot, "worker_healthy": fresh,
            "flagged_count": sum(row["flagged"] for row in snapshot["items"])}


@app.get("/stream/drift")
def stream_drift(limit: int = Query(default=1000, ge=100, le=10000)) -> dict:
    snapshot = stream_snapshot(limit)
    reference = app.state.manifest.get("drift_reference")
    rows = snapshot["items"]
    if not reference or len(rows) < 100:
        return {"available": False, "sample_count": len(rows),
                "reason": "Need a validation reference and at least 100 scored events"}
    current = reference_distribution([r["risk_score"] for r in rows], [r["amount"] for r in rows])
    psi = {key: population_stability(reference[key], current[key]) for key in current}
    return {"available": True, "sample_count": len(rows), "psi": psi,
            "warning": any(value >= 0.25 for value in psi.values()),
            "model_run_id": app.state.manifest["run_id"],
            "interpretation": "Unlabeled distribution shift only; does not measure fraud accuracy"}


@app.post("/score", response_model=ScoreResponse)
def score(transaction: TransactionRequest) -> ScoreResponse:
    if not hasattr(app.state, "model"):
        raise HTTPException(status_code=503, detail="Model is not loaded")
    frame = scoring_frame([transaction.model_dump()])
    try:
        probability = float(app.state.model.predict_proba(frame)[0, 1])
    except (TypeError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    manifest = app.state.manifest
    threshold = float(manifest["threshold"])
    return ScoreResponse(
        risk_score=probability,
        threshold=threshold,
        flagged_by_model=probability >= threshold,
        model_family=manifest["model_family"],
        model_run_id=manifest["run_id"],
        label_semantics=manifest["label_semantics"],
    )


@app.post("/explain")
def explain(transaction: TransactionRequest) -> dict:
    manifest = app.state.manifest
    background = manifest.get("explainability")
    if not background:
        raise HTTPException(status_code=503, detail="Retrain the model to enable explanations")
    frame = scoring_frame([transaction.model_dump()])
    result = explain_linear(app.state.model, frame, background)[0]
    probability = float(app.state.model.predict_proba(frame)[0, 1])
    return {**result, "risk_score": probability, "threshold": manifest["threshold"],
            "method": background["method"], "output_space": background["output_space"],
            "model_run_id": manifest["run_id"]}


class ReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status: Literal["acknowledged", "closed"]
    reviewer: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_. -]+$")


@app.get("/alerts")
def alerts(limit: int = Query(default=100, ge=1, le=1000),
           status: Literal["new", "acknowledged", "closed", "all"] = "new") -> dict:
    if not Path(STREAM_DB).is_file():
        return {"items": [], "available": False}
    try:
        with closing(sqlite3.connect(f"file:{STREAM_DB}?mode=ro", uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute(
                "SELECT s.transaction_id,s.customer_id,s.event_time,s.amount,s.currency,s.risk_score,"
                "s.model_run_id,s.scored_at,s.explanation_json,coalesce(a.status,'new') AS status,a.reviewer,a.updated_at "
                "FROM scores s LEFT JOIN review_audit a ON a.id=(SELECT max(id) FROM review_audit "
                "WHERE transaction_id=s.transaction_id) WHERE s.flagged=1 AND s.model_run_id=? "
                "AND (?='all' OR coalesce(a.status,'new')=?) ORDER BY s.scored_at DESC,s.event_ns DESC LIMIT ?",
                (app.state.manifest["run_id"], status, status, limit),
            ).fetchall()
        items = []
        for row in rows:
            item = dict(row)
            raw = item.pop("explanation_json")
            item["explanation"] = json.loads(raw) if raw else None
            items.append(item)
        return {"items": items, "available": True}
    except sqlite3.Error as error:
        raise HTTPException(status_code=503, detail="Alert store unavailable; start the risk worker") from error


@app.post("/alerts/{transaction_id}/review")
def review_alert(transaction_id: str, body: ReviewRequest, request: Request) -> dict:
    authorize_reviewer(request)
    if not Path(STREAM_DB).is_file():
        raise HTTPException(status_code=503, detail="Alert store unavailable")
    try:
        with closing(sqlite3.connect(STREAM_DB, timeout=10)) as db:
            with db:
                db.execute("BEGIN IMMEDIATE")
                score_row = db.execute("SELECT flagged FROM scores WHERE transaction_id=?", (transaction_id,)).fetchone()
                if not score_row or not score_row[0]:
                    raise HTTPException(status_code=404, detail="Flagged transaction not found")
                previous = db.execute("SELECT status FROM review_audit WHERE transaction_id=? ORDER BY id DESC LIMIT 1",
                                      (transaction_id,)).fetchone()
                current = previous[0] if previous else "new"
                if (current, body.status) not in {("new", "acknowledged"), ("acknowledged", "closed")}:
                    raise HTTPException(status_code=409, detail=f"Cannot transition from {current} to {body.status}")
                db.execute("INSERT INTO review_audit(transaction_id,status,reviewer,updated_at) VALUES (?,?,?,?)",
                           (transaction_id, body.status, body.reviewer, datetime.now(timezone.utc).isoformat()))
        return {"transaction_id": transaction_id, "status": body.status}
    except sqlite3.Error as error:
        raise HTTPException(status_code=503, detail="Alert store unavailable") from error
