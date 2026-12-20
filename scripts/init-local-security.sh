#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 - <<'PY'
from pathlib import Path
import secrets
p = Path(".env")
if not p.exists():
    raise SystemExit("Create .env from .env.example first.")
text = p.read_text()
for name in ("BANKSTREAM_API_TOKEN", "BANKSTREAM_REVIEW_TOKEN", "GRAFANA_ADMIN_PASSWORD"):
    existing = next((line.partition("=")[2].strip() for line in text.splitlines()
                     if line.startswith(name + "=")), "")
    if existing:
        continue
    value = secrets.token_urlsafe(32)
    lines = [line for line in text.splitlines() if not line.startswith(name + "=")]
    text = "\n".join(lines) + f"\n{name}={value}\n"
p.write_text(text)
p.chmod(0o600)
print("Local credentials initialized in .env. Keep this file private.")
PY
