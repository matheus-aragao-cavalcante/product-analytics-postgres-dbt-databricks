"""Environment-driven configuration for Trailmint ingestion."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from ingestion import PROJECT_NAME, SOURCE_NAME

logger = logging.getLogger(__name__)

# Public default salt permitted ONLY for synthetic generation or explicit --allow-dev-salt runs.
DEV_PII_SALT = "trailmint-local-dev-salt"


@dataclass(frozen=True)
class IngestionConfig:
    """Runtime settings for PostgreSQL extraction, synthetic generation, and landing."""

    source_name: str = SOURCE_NAME
    project_name: str = PROJECT_NAME
    pg_dsn: str | None = None
    pii_salt: str | None = None
    landing_dir: Path = Path("data/landing")
    state_dir: Path = Path("data/state")
    overlap_minutes: int = 10
    batch_size: int = 5000
    max_retries: int = 4
    base_backoff_seconds: float = 0.5
    databricks_catalog: str = "workspace"
    databricks_schema: str = PROJECT_NAME
    databricks_host: str | None = None
    databricks_token: str | None = None

    @classmethod
    def from_env(cls) -> IngestionConfig:
        """Build configuration from environment variables with safe local defaults."""
        raw_salt = (os.getenv("APP_PII_SALT") or "").strip()
        return cls(
            pg_dsn=os.getenv("PG_DSN") or None,
            pii_salt=raw_salt or None,
            landing_dir=Path(os.getenv("LANDING_DIR") or "data/landing"),
            state_dir=Path(os.getenv("STATE_DIR") or "data/state"),
            overlap_minutes=int(os.getenv("EXTRACT_OVERLAP_MINUTES") or "10"),
            batch_size=int(os.getenv("EXTRACT_BATCH_SIZE") or "5000"),
            max_retries=int(os.getenv("EXTRACT_MAX_RETRIES") or "4"),
            base_backoff_seconds=float(os.getenv("EXTRACT_BASE_BACKOFF_SECONDS") or "0.5"),
            databricks_catalog=os.getenv("DATABRICKS_CATALOG") or "workspace",
            databricks_schema=os.getenv("DATABRICKS_SCHEMA") or PROJECT_NAME,
            databricks_host=os.getenv("DATABRICKS_HOST") or None,
            databricks_token=os.getenv("DATABRICKS_TOKEN") or None,
        )


def validate_pg_dsn(dsn: str) -> None:
    """Warn on known Supabase connection pitfalls without blocking valid DSNs."""
    parsed = urlparse(dsn)
    host = (parsed.hostname or "").lower()
    port = parsed.port

    if host.startswith("db.") and host.endswith(".supabase.co"):
        logger.warning(
            "Direct Supabase host '%s' is IPv6-only on free/standard plans (GitHub runners have no IPv6). "
            "Prefer the IPv4 shared pooler in session mode on port 5432.",
            host,
        )
    if "pooler.supabase.com" in host and port == 6543:
        logger.warning(
            "Supabase transaction pooler on port 6543 disables prepared statements, which breaks psycopg 3 "
            "auto-prepared queries. Switch to session mode on port 5432."
        )
    if "supabase." in host and "sslmode=" not in dsn.lower():
        logger.warning("Supabase DSN does not specify sslmode=require; SSL is not enforced by default.")
