#!/usr/bin/env python3
"""Create local-only Superset credentials without displaying them."""

from pathlib import Path
import secrets

env_file = Path(__file__).resolve().parents[1] / ".env"
lines = env_file.read_text().splitlines() if env_file.exists() else []
values = {line.split("=", 1)[0]: i for i, line in enumerate(lines) if "=" in line}
defaults = {
    "SUPERSET_SECRET_KEY": secrets.token_urlsafe(48),
    "SUPERSET_ADMIN_USERNAME": "admin",
    "SUPERSET_ADMIN_PASSWORD": secrets.token_urlsafe(24),
}
for key, generated in defaults.items():
    index = values.get(key)
    if index is None:
        lines.append(f"{key}={generated}")
    elif not lines[index].split("=", 1)[1]:
        lines[index] = f"{key}={generated}"
env_file.write_text("\n".join(lines).rstrip() + "\n")
env_file.chmod(0o600)
print("Superset local credentials are ready in .env (values hidden).")
