"""Incremental extraction orchestration from PostgreSQL to Parquet landing."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from ingestion.config import IngestionConfig
from ingestion.landing import LandingWriter, LocalLanding, VolumeLanding
from ingestion.postgres_client import PostgresClient
from ingestion.schemas import TABLE_ORDER, TABLE_SPECS, records_to_arrow_table, to_naive_utc
from ingestion.state import Watermark, WatermarkStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableExtractionResult:
    """Outcome summary for extracting one source table."""

    table: str
    rows: int
    batch_id: str
    destination: str | None
    watermark: Watermark | None


def make_batch_id(now: datetime | None = None) -> str:
    """Create a sortable, collision-free immutable batch identifier."""
    ts = (now or datetime.now(UTC)).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:8]}"


def _compute_new_watermark(
    table_name: str,
    rows: Sequence[dict[str, object]],
    *,
    batch_id: str,
    extracted_at: datetime,
    previous: Watermark | None = None,
) -> Watermark:
    spec = TABLE_SPECS[table_name]
    extracted_iso = extracted_at.isoformat()

    if spec.cursor_mode == "id_hwm":
        max_id = max(int(r["id"]) for r in rows)  # type: ignore[arg-type]
        if previous is not None and previous.cursor_value is not None:
            max_id = max(max_id, int(previous.cursor_value))

        best_created_at: datetime | None = (
            to_naive_utc(previous.max_created_at) if previous is not None and previous.max_created_at else None
        )
        for row in rows:
            raw_created = row.get("created_at")
            if raw_created is None:
                continue
            row_created = to_naive_utc(raw_created)  # type: ignore[arg-type]
            if row_created is not None and (best_created_at is None or row_created > best_created_at):
                best_created_at = row_created

        return Watermark(
            table=table_name,
            cursor_column=spec.cursor_column,
            cursor_value=max_id,
            last_id=str(max_id),
            last_batch_id=batch_id,
            last_extracted_at=extracted_iso,
            rows_extracted=len(rows),
            max_created_at=best_created_at.isoformat() if best_created_at is not None else None,
        )

    best_ts: datetime | None = None
    best_id: str | None = None
    for row in rows:
        row_ts = to_naive_utc(row["updated_at"])  # type: ignore[arg-type]
        row_id = str(row["id"])
        if row_ts is None:
            continue
        if best_ts is None or (row_ts, row_id) > (best_ts, best_id or ""):
            best_ts = row_ts
            best_id = row_id

    if best_ts is None:
        raise ValueError(f"Could not compute updated_at watermark for '{table_name}'")

    # Keep the watermark monotonic even if a hard-deleted tail row leaves only older rows in the overlap window.
    if previous is not None and previous.cursor_value is not None:
        prev_ts = to_naive_utc(str(previous.cursor_value))
        prev_id = previous.last_id or ""
        if prev_ts is not None and (prev_ts, prev_id) > (best_ts, best_id or ""):
            best_ts = prev_ts
            best_id = previous.last_id

    return Watermark(
        table=table_name,
        cursor_column=spec.cursor_column,
        cursor_value=best_ts.isoformat(),
        last_id=best_id,
        last_batch_id=batch_id,
        last_extracted_at=extracted_iso,
        rows_extracted=len(rows),
    )


def extract_table(
    client: PostgresClient,
    landing: LandingWriter,
    state_store: WatermarkStore,
    table_name: str,
    *,
    overlap_minutes: int = 10,
    batch_size: int = 5000,
    batch_id: str | None = None,
    extracted_at: datetime | None = None,
    full_refresh: bool = False,
) -> TableExtractionResult:
    """Incrementally extract a single PostgreSQL table into an immutable Parquet batch."""
    if table_name not in TABLE_SPECS:
        raise KeyError(f"Unknown table '{table_name}'. Expected one of: {', '.join(TABLE_ORDER)}")

    run_extracted_at = to_naive_utc(extracted_at or datetime.now(UTC))
    if run_extracted_at is None:
        raise ValueError("extracted_at cannot be None")
    effective_batch_id = batch_id or make_batch_id(run_extracted_at.replace(tzinfo=UTC))

    prev_wm = None if full_refresh else state_store.get(table_name)
    cursor_start = None if full_refresh else state_store.effective_cursor_start(table_name, overlap_minutes)
    overlap_start = None if full_refresh else state_store.effective_overlap_start(table_name, overlap_minutes)
    logger.info(
        "Extracting '%s' (cursor_start=%s, overlap_start=%s, batch_id=%s)",
        table_name,
        cursor_start,
        overlap_start,
        effective_batch_id,
    )

    collected: list[dict[str, object]] = []
    for page in client.iter_pages(
        table_name,
        cursor_start=cursor_start,
        overlap_start=overlap_start,
        batch_size=batch_size,
    ):
        collected.extend(page)

    if not collected:
        logger.info("No new or updated rows for '%s'; keeping existing watermark", table_name)
        return TableExtractionResult(
            table=table_name,
            rows=0,
            batch_id=effective_batch_id,
            destination=None,
            watermark=state_store.get(table_name),
        )

    arrow_table = records_to_arrow_table(
        table_name,
        collected,
        extracted_at=run_extracted_at,
        batch_id=effective_batch_id,
    )
    destination = landing.write_table(table_name, arrow_table, effective_batch_id)
    new_wm = _compute_new_watermark(
        table_name,
        collected,
        batch_id=effective_batch_id,
        extracted_at=run_extracted_at,
        previous=prev_wm,
    )
    state_store.set(new_wm)

    logger.info(
        "Landed %d rows for '%s' -> %s (watermark=%s)",
        len(collected),
        table_name,
        destination,
        new_wm.cursor_value,
    )
    return TableExtractionResult(
        table=table_name,
        rows=len(collected),
        batch_id=effective_batch_id,
        destination=destination,
        watermark=new_wm,
    )


def extract_all(
    config: IngestionConfig,
    *,
    tables: Sequence[str] | None = None,
    landing: LandingWriter | None = None,
    client: PostgresClient | None = None,
    state_store: WatermarkStore | None = None,
    batch_id: str | None = None,
    extracted_at: datetime | None = None,
    full_refresh: bool = False,
) -> list[TableExtractionResult]:
    """Extract all (or selected) Trailmint tables incrementally."""
    if client is None:
        if not config.pg_dsn:
            raise ValueError("PG_DSN is required for PostgreSQL extraction.")
        if not config.pii_salt:
            raise ValueError("APP_PII_SALT is required for PostgreSQL extraction.")
        client = PostgresClient(
            config.pg_dsn,
            pii_salt=config.pii_salt,
            max_retries=config.max_retries,
            base_backoff_seconds=config.base_backoff_seconds,
        )

    writer = landing or LocalLanding(config.landing_dir, source_name=config.source_name)
    store = state_store or WatermarkStore(config.state_dir, source_name=config.source_name)
    target_tables = tuple(tables) if tables is not None else TABLE_ORDER

    run_extracted_at = to_naive_utc(extracted_at or datetime.now(UTC))
    if run_extracted_at is None:
        raise ValueError("extracted_at cannot be None")
    effective_batch_id = batch_id or make_batch_id(run_extracted_at.replace(tzinfo=UTC))

    results: list[TableExtractionResult] = []
    for table_name in target_tables:
        results.append(
            extract_table(
                client,
                writer,
                store,
                table_name,
                overlap_minutes=config.overlap_minutes,
                batch_size=config.batch_size,
                batch_id=effective_batch_id,
                extracted_at=run_extracted_at,
                full_refresh=full_refresh,
            )
        )
    return results


def upload_landing_to_volume(
    config: IngestionConfig,
    *,
    tables: list[str] | None = None,
    volume_landing: VolumeLanding | None = None,
) -> dict[str, list[str]]:
    """Upload local landing Parquet files to the Databricks Unity Catalog Volume."""
    local = LocalLanding(config.landing_dir, source_name=config.source_name)
    volume = volume_landing or VolumeLanding(
        catalog=config.databricks_catalog,
        schema=config.databricks_schema,
        source_name=config.source_name,
        max_retries=config.max_retries,
        base_backoff_seconds=config.base_backoff_seconds,
    )
    return volume.upload_local_landing(local, tables=tables)
