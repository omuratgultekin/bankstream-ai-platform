"""Train the baseline on first M4 startup; keep the saved run on restarts."""

import json
import os
from pathlib import Path

from bankstream_ml.training import DEFAULT_MANIFEST, train

manifest_path = Path(os.getenv("M4_MODEL_MANIFEST", DEFAULT_MANIFEST))
if manifest_path.is_file():
    manifest = json.loads(manifest_path.read_text())
    print(f"M4_MODEL_REUSE run_id={manifest['run_id']}", flush=True)
else:
    train(manifest_path=str(manifest_path))
