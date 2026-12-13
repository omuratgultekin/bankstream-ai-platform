"""FastAPI endpoint for the locally tracked synthetic transaction baseline."""

import json
import os
from datetime import datetime
from pathlib import Path
from typing import Literal

import mlflow
import mlflow.sklearn
import pandas as pd
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

MANIFEST_PATH = Path(os.getenv("M4_MODEL_MANIFEST", "/mlflow/active/manifest.json"))
TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
app = FastAPI(
    title="BankStream Synthetic Transaction Scoring API",
    version="1.0.0",
    description=(
        "Local portfolio baseline for synthetic scenario labels. Scores are not verified "
        "fraud findings, financial advice, or a production banking decision."
    ),
)


class TransactionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_time: datetime
    amount: float = Field(gt=0, le=1_000_000)
    currency: str = Field(min_length=3, max_length=3)
    merchant_category: Literal["grocery", "travel", "fuel", "online", "utilities"]
    country: Literal["GB", "IE", "FR", "DE"]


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


@app.post("/score", response_model=ScoreResponse)
def score(transaction: TransactionRequest) -> ScoreResponse:
    if not hasattr(app.state, "model"):
        raise HTTPException(status_code=503, detail="Model is not loaded")
    frame = pd.DataFrame([transaction.model_dump()])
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
