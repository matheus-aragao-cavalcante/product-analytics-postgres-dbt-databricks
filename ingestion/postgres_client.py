"""PostgreSQL client (psycopg 3) with keyset pagination, server-side cursors, and in-DB PII hashing."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

from ingestion.config import validate_pg_dsn
from ingestion.retry import retry_with_backoff
from ingestion.schemas import TABLE_ORDER, TABLE_SPECS, to_naive_utc

logger = logging.getLogger(__name__)

SCHEMA_SQL_PATH = Path(__file__).parent / "sql" / "schema.sql"

# Column projections executed against PostgreSQL.
# Note: `public.users.email` is hashed inside PostgreSQL via built-in `sha256()` (PG 11+, no extension)
# so raw email PII never leaves the database over the wire.
SELECT_COLUMNS_SQL: dict[str, str] = {
    "plans": (
        "id, name, billing_interval, price_usd, trial_days, active, updated_at"
    ),
    "users": (
        "id::text AS id, "
        "encode(sha256(convert_to(%(pii_salt)s::text || ':' || lower(trim(email)), 'UTF8')), 'hex') AS email_sha256, "
        "lower(split_part(trim(email), '@', 2)) AS email_domain, "
        "created_at, updated_at, country_code, signup_platform, acquisition_channel, "
        "marketing_opt_in, birth_year, deleted_at"
    ),
    "sessions": (
        "id::text AS id, user_id::text AS user_id, platform, app_version, started_at, ended_at, updated_at"
    ),
    "workouts": (
        "id::text AS id, user_id::text AS user_id, workout_type, started_at, completed_at, "
        "duration_seconds, calories, updated_at"
    ),
    "subscriptions": (
        "id::text AS id, user_id::text AS user_id, plan_id, status, trial_started_at, trial_ends_at, "
        "started_at, current_period_start, current_period_end, canceled_at, cancel_reason, updated_at"
    ),
    "payments": (
        "id::text AS id, subscription_id::text AS subscription_id, user_id::text AS user_id, "
        "amount_usd, status, paid_at, provider, updated_at"
    ),
    "events": (
        "id, user_id::text AS user_id, session_id::text AS session_id, event_name, event_ts, "
        "properties ->> 'workout_type' AS workout_type, "
        "properties ->> 'paywall_variant' AS paywall_variant, "
        "properties ->> 'source_screen' AS source_screen, "
        "properties ->> 'plan_id' AS plan_id, "
        "properties::text AS properties_json, "
        "created_at"
    ),
}

# Raw source columns for bulk loading synthetic data into PostgreSQL.
POSTGRES_COPY_COLUMNS: dict[str, tuple[str, ...]] = {
    "plans": ("id", "name", "billing_interval", "price_usd", "trial_days", "active", "updated_at"),
    "users": (
        "id",
        "email",
        "created_at",
        "updated_at",
        "country_code",
        "signup_platform",
        "acquisition_channel",
        "marketing_opt_in",
        "birth_year",
        "deleted_at",
    ),
    "sessions": ("id", "user_id", "platform", "app_version", "started_at", "ended_at", "updated_at"),
    "workouts": (
        "id",
        "user_id",
        "workout_type",
        "started_at",
        "completed_at",
        "duration_seconds",
        "calories",
        "updated_at",
    ),
    "subscriptions": (
        "id",
        "user_id",
        "plan_id",
        "status",
        "trial_started_at",
        "trial_ends_at",
        "started_at",
        "current_period_start",
        "current_period_end",
        "canceled_at",
        "cancel_reason",
        "updated_at",
    ),
    "payments": ("id", "subscription_id", "user_id", "amount_usd", "status", "paid_at", "provider", "updated_at"),
    "events": ("id", "user_id", "session_id", "event_name", "event_ts", "properties", "created_at"),
}


def _as_utc_aware(value: datetime | str) -> datetime:
    naive = to_naive_utc(value)
    if naive is None:
        raise ValueError("Timestamp parameter cannot be None")
    return naive.replace(tzinfo=UTC)


def build_page_query(
    table_name: str,
    *,
    cursor_start: datetime | int | None,
    last_ts: datetime | None,
    last_id: str | int | None,
    batch_size: int,
    pii_salt: str,
    overlap_start: datetime | None = None,
) -> tuple[str, dict[str, Any]]:
    """Build deterministic keyset-paginated SQL and bind parameters for a single page.

    ``id_hwm`` tables (``events``) read ``id > hwm`` and, when ``overlap_start`` is given, also re-read
    ``created_at >= overlap_start`` so rows whose identity id was assigned before a later id committed are
    not lost; every page after the first adds ``id > last_id`` (keyset on ``id``). ``updated_at_keyset``
    tables start at ``cursor_start`` (watermark minus overlap) and page on ``(updated_at, id)``.
    """
    spec = TABLE_SPECS[table_name]
    cols_sql = SELECT_COLUMNS_SQL[table_name]
    params: dict[str, Any] = {"limit": batch_size}

    if table_name == "users":
        params["pii_salt"] = pii_salt

    if spec.cursor_mode == "id_hwm":
        predicates: list[str] = []
        if cursor_start is not None:
            if not isinstance(cursor_start, int) or isinstance(cursor_start, bool):
                raise TypeError(f"Expected int cursor_start for '{table_name}', got {type(cursor_start).__name__}")
            params["hwm"] = int(cursor_start)
            if overlap_start is not None:
                params["overlap_start"] = _as_utc_aware(overlap_start)
                predicates.append("(id > %(hwm)s OR created_at >= %(overlap_start)s)")
            else:
                predicates.append("id > %(hwm)s")
        if last_id is not None:
            params["last_id"] = int(last_id)
            predicates.append("id > %(last_id)s")

        if predicates:
            where_clause = " AND ".join(predicates)
            sql = f"SELECT {cols_sql} FROM public.{table_name} WHERE {where_clause} ORDER BY id ASC LIMIT %(limit)s"
        else:
            sql = f"SELECT {cols_sql} FROM public.{table_name} ORDER BY id ASC LIMIT %(limit)s"
        return sql, params

    # updated_at keyset mode
    pk_cast = f"::{spec.pk_sql_type}"
    if last_ts is not None and last_id is not None:
        params["last_ts"] = _as_utc_aware(last_ts)
        params["last_id"] = str(last_id)
        sql = (
            f"SELECT {cols_sql} FROM public.{table_name} "
            f"WHERE (updated_at > %(last_ts)s OR (updated_at = %(last_ts)s AND id > %(last_id)s{pk_cast})) "
            "ORDER BY updated_at ASC, id ASC LIMIT %(limit)s"
        )
    elif cursor_start is not None:
        if not isinstance(cursor_start, datetime):
            raise TypeError(f"Expected datetime cursor_start for '{table_name}', got {type(cursor_start).__name__}")
        params["cursor_start"] = _as_utc_aware(cursor_start)
        sql = (
            f"SELECT {cols_sql} FROM public.{table_name} "
            "WHERE updated_at >= %(cursor_start)s "
            "ORDER BY updated_at ASC, id ASC LIMIT %(limit)s"
        )
    else:
        sql = f"SELECT {cols_sql} FROM public.{table_name} ORDER BY updated_at ASC, id ASC LIMIT %(limit)s"

    return sql, params


class PostgresClient:
    """Read-only incremental extractor client backed by psycopg 3."""

    def __init__(
        self,
        dsn: str,
        *,
        pii_salt: str,
        max_retries: int = 4,
        base_backoff_seconds: float = 0.5,
        connect_fn: Callable[..., Any] | None = None,
    ) -> None:
        validate_pg_dsn(dsn)
        self.dsn = dsn
        self.pii_salt = pii_salt
        self.max_retries = max_retries
        self.base_backoff_seconds = base_backoff_seconds
        self._connect_fn = connect_fn or psycopg.connect

    def _open_connection(self) -> Any:
        conn = self._connect_fn(self.dsn)
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
        conn.commit()
        return conn

    def _fetch_single_page(
        self,
        table_name: str,
        sql: str,
        params: dict[str, Any],
        page_index: int,
        batch_size: int,
    ) -> list[dict[str, Any]]:
        def _run() -> list[dict[str, Any]]:
            with self._open_connection() as conn:
                cursor_name = f"trailmint_{table_name}_p{page_index}"
                with conn.cursor(name=cursor_name, row_factory=dict_row) as cur:
                    if hasattr(cur, "itersize"):
                        cur.itersize = min(batch_size, 1000)
                    cur.execute(sql, params)
                    rows = list(cur.fetchall())
                conn.commit()
                return rows

        return retry_with_backoff(
            _run,
            max_retries=self.max_retries,
            base_delay=self.base_backoff_seconds,
            operation=f"postgres fetch {table_name} page {page_index}",
        )

    def iter_pages(
        self,
        table_name: str,
        *,
        cursor_start: datetime | int | None = None,
        overlap_start: datetime | None = None,
        batch_size: int = 5000,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield keyset-paginated chunks of row dicts from PostgreSQL."""
        spec = TABLE_SPECS[table_name]
        last_ts: datetime | None = None
        last_id: str | int | None = None
        page_index = 0

        while True:
            sql, params = build_page_query(
                table_name,
                cursor_start=cursor_start,
                last_ts=last_ts,
                last_id=last_id,
                batch_size=batch_size,
                pii_salt=self.pii_salt,
                overlap_start=overlap_start,
            )
            rows = self._fetch_single_page(table_name, sql, params, page_index, batch_size)
            if not rows:
                break

            yield rows

            if len(rows) < batch_size:
                break

            tail = rows[-1]
            if spec.cursor_mode == "id_hwm":
                last_id = int(tail["id"])
            else:
                tail_ts = to_naive_utc(tail["updated_at"])
                if tail_ts is None:
                    raise ValueError(f"Table '{table_name}' returned NULL updated_at during pagination")
                last_ts = tail_ts
                last_id = str(tail["id"])

            page_index += 1


def apply_schema(dsn: str, schema_path: Path = SCHEMA_SQL_PATH) -> None:
    """Apply the Trailmint PostgreSQL DDL idempotently."""
    ddl = schema_path.read_text(encoding="utf-8")
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(ddl)
        conn.commit()


def load_rows_to_postgres(
    dsn: str,
    table_rows: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    truncate: bool = True,
) -> dict[str, int]:
    """Apply schema and bulk-load synthetic rows into PostgreSQL via COPY."""
    apply_schema(dsn)
    counts: dict[str, int] = {}

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            if truncate:
                rev_tables = ", ".join(f"public.{t}" for t in reversed(TABLE_ORDER))
                cur.execute(f"TRUNCATE TABLE {rev_tables} CASCADE")

            for table_name in TABLE_ORDER:
                rows = table_rows.get(table_name, ())
                cols = POSTGRES_COPY_COLUMNS[table_name]
                col_list = ", ".join(cols)
                if rows:
                    with cur.copy(f"COPY public.{table_name} ({col_list}) FROM STDIN") as copy:
                        for row in rows:
                            values = []
                            for col in cols:
                                val = row[col]
                                if table_name == "events" and col == "properties" and isinstance(val, Mapping):
                                    val = json.dumps(val, sort_keys=True, separators=(",", ":"))
                                values.append(val)
                            copy.write_row(values)
                counts[table_name] = len(rows)

            # Advance the events identity sequence past the max loaded id so future INSERTs succeed.
            cur.execute(
                "SELECT setval("
                "pg_get_serial_sequence('public.events', 'id'), "
                "COALESCE((SELECT MAX(id) FROM public.events), 1), "
                "EXISTS (SELECT 1 FROM public.events)"
                ")"
            )
        conn.commit()

    return counts
