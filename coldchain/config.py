"""Credentials: one .env file in the repo root, copied from the quickstart's credential card.

cp ../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env .env
"""

from __future__ import annotations

import sys
from pathlib import Path

from dotenv import dotenv_values

REQUIRED = {
    "kafka": (
        "F1_KAFKA_BOOTSTRAP",
        "F1_KAFKA_API_KEY",
        "F1_KAFKA_API_SECRET",
        "F1_SCHEMA_REGISTRY_URL",
        "F1_SR_API_KEY",
        "F1_SR_API_SECRET",
    ),
    "flink": (
        "F1_FLINK_REST_ENDPOINT",
        "F1_FLINK_API_KEY",
        "F1_FLINK_API_SECRET",
        "F1_ORGANIZATION_ID",
        "F1_ENVIRONMENT_ID",
        "F1_COMPUTE_POOL_ID",
        "F1_CATALOG",
        "F1_DATABASE",
    ),
    "lightning": ("F1_REGION", "F1_ENVIRONMENT_ID", "F1_CLUSTER_ID", "F1_RTCE_API_KEY", "F1_RTCE_API_SECRET"),
}

FIX = "Copy the quickstart card into this repo:  cp ../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env .env"


def project_root() -> Path:
    here = Path.cwd()
    for p in (here, *here.parents):
        if (p / "pyproject.toml").exists() and (p / "coldchain").is_dir():
            return p
    return Path(__file__).resolve().parent.parent


def load(*needs: str, path: str | None = None) -> dict[str, str]:
    """Read .env (or `path`) and exit with a clear fix if any key a command needs is missing."""
    env_path = Path(path) if path else project_root() / ".env"
    if not env_path.exists():
        sys.exit(f"No credentials file at {env_path}.\n{FIX}")
    values = {k: (v or "").strip() for k, v in dotenv_values(env_path).items()}
    missing = [k for need in needs for k in REQUIRED[need] if not values.get(k)]
    if missing:
        sys.exit(f"{env_path} is missing: {', '.join(sorted(set(missing)))}\n{FIX}")
    return values
