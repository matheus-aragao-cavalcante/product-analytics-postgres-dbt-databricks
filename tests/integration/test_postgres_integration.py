"""End-to-end PostgreSQL 17 integration test (skipped when PG_DSN is unset).

Validates the real extraction path against a live PostgreSQL instance:
1. Applies `ingestion/sql/schema.sql` and loads deterministic synthetic data.
2. Runs initial extraction (`extract_all`) -> asserts row parity, Parquet schemas,
   in-DB salted SHA-256 email hashing (raw emails never land), JSONB flattening, and watermarks.
3. Mutates rows in PostgreSQL (subscription cancellations, user soft deletes, new append-only events) and
   re-inserts a "late-committing" event whose id is below the events high-water mark (deleted before run 1).
4. Runs incremental extraction (`extract_all`) -> asserts watermark advancement, exact row deltas including
   the events overlap re-read, and that the late-committing event is picked up without the watermark moving back.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
import pytest

from ingestion.config import IngestionConfig
from ingestion.extract import extract_all
from ingestion.landing import LocalLanding
from ingestion.postgres_client import load_rows_to_postgres
from ingestion.schemas import SCHEMAS, TABLE_ORDER, hash_email, to_naive_utc
from ingestion.state import WatermarkStore
from ingestion.synthetic import generate_synthetic_dataset

PG_DSN = os.getenv("PG_DSN", "").strip()

pytestmark = pytest.mark.skipif(
    not PG_DSN,
    reason="PG_DSN not set; skipping PostgreSQL integration test",
)


def test_postgres_initial_and_incremental_extraction(tmp_path: Path) -> None:
    pii_salt = "integration-test-salt-2026"
    dataset = generate_synthetic_dataset(seed=42, scale=0.05, pii_salt=pii_salt)
    loaded_counts = load_rows_to_postgres(PG_DSN, dataset.postgres_rows, truncate=True)

    # Simulate an in-flight transaction holding an identity id below max(id):
    # remove one event X before Run 1 and re-insert it before Run 2 inside the overlap window.
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute("SELECT MAX(id) FROM public.events")
            max_event_id_initial = int(cur.fetchone()[0])  # type: ignore[index]
            cur.execute(
                """
                SELECT id, user_id::text, session_id::text, event_name, event_ts, properties::text, created_at
                FROM public.events
                WHERE id < %s
                ORDER BY id DESC
                OFFSET 50
                LIMIT 1
                """,
                (max_event_id_initial,),
            )
            late_event_row = cur.fetchone()
            assert late_event_row is not None
            late_event_id = int(late_event_row[0])
            assert late_event_id < max_event_id_initial
            cur.execute("DELETE FROM public.events WHERE id = %s", (late_event_id,))
        conn.commit()

    landing_dir = tmp_path / "landing"
    state_dir = tmp_path / "state"
    config = IngestionConfig(
        pg_dsn=PG_DSN,
        pii_salt=pii_salt,
        landing_dir=landing_dir,
        state_dir=state_dir,
        overlap_minutes=10,
        batch_size=250,  # forces multi-page keyset pagination on every large table
    )

    # --- Run 1: Initial full extract ---
    run1_results = {
        r.table: r
        for r in extract_all(
            config,
            batch_id="int_run_001",
            extracted_at=datetime(2026, 12, 1, 0, 0, 0),
        )
    }

    local = LocalLanding(landing_dir)
    store = WatermarkStore(state_dir)

    for table_name in TABLE_ORDER:
        res = run1_results[table_name]
        expected_run1 = loaded_counts[table_name] - 1 if table_name == "events" else loaded_counts[table_name]
        assert res.rows == expected_run1, f"{table_name} initial count mismatch"
        assert res.destination is not None
        tbl = pq.read_table(res.destination)
        assert tbl.schema.equals(SCHEMAS[table_name])
        assert store.get(table_name) is not None

    # Confirm the simulated in-flight event X was not landed in Run 1.
    ev_run1_ids = set(pq.read_table(run1_results["events"].destination).column("id").to_pylist())
    assert late_event_id not in ev_run1_ids

    # Verify in-PostgreSQL SHA-256 hashing matches Python hash_email() and raw email never landed.
    users_parquet = pq.read_table(run1_results["users"].destination)
    assert "email" not in users_parquet.schema.names
    parquet_hash_by_id = dict(
        zip(
            users_parquet.column("id").to_pylist(),
            users_parquet.column("email_sha256").to_pylist(),
            strict=True,
        )
    )
    sample_src_user = dataset.postgres_rows["users"][0]
    assert parquet_hash_by_id[sample_src_user["id"]] == hash_email(sample_src_user["email"], pii_salt)

    # Record pre-mutation watermarks.
    prev_sub_wm = to_naive_utc(str(store.get("subscriptions").cursor_value))  # type: ignore[union-attr]
    prev_user_wm = to_naive_utc(str(store.get("users").cursor_value))  # type: ignore[union-attr]
    prev_event_state = store.get("events")
    assert prev_event_state is not None
    prev_event_wm = int(prev_event_state.cursor_value)  # type: ignore[arg-type]
    prev_event_max_created_at = to_naive_utc(prev_event_state.max_created_at)
    assert prev_sub_wm is not None
    assert prev_user_wm is not None
    assert prev_event_wm == max_event_id_initial
    assert prev_event_max_created_at is not None

    new_sub_ts = prev_sub_wm + timedelta(hours=1)
    new_user_ts = prev_user_wm + timedelta(hours=1)

    # --- Mutate PostgreSQL between Run 1 and Run 2 ---
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")

            # Update 3 subscriptions.
            cur.execute(
                """
                WITH target AS (
                    SELECT id FROM public.subscriptions ORDER BY id ASC LIMIT 3
                )
                UPDATE public.subscriptions s
                SET status = 'canceled',
                    canceled_at = %s,
                    cancel_reason = 'integration_test',
                    updated_at = %s
                FROM target
                WHERE s.id = target.id
                RETURNING s.id::text
                """,
                (new_sub_ts, new_sub_ts),
            )
            mutated_sub_ids = {row[0] for row in cur.fetchall()}
            assert len(mutated_sub_ids) == 3

            # Soft-delete 2 users.
            cur.execute(
                """
                WITH target AS (
                    SELECT id FROM public.users WHERE deleted_at IS NULL ORDER BY id ASC LIMIT 2
                )
                UPDATE public.users u
                SET deleted_at = %s,
                    updated_at = %s
                FROM target
                WHERE u.id = target.id
                RETURNING u.id::text
                """,
                (new_user_ts, new_user_ts),
            )
            mutated_user_ids = {row[0] for row in cur.fetchall()}
            assert len(mutated_user_ids) == 2

            # Re-insert late-committing event X with its original id and created_at inside the overlap window.
            cur.execute(
                """
                INSERT INTO public.events (id, user_id, session_id, event_name, event_ts, properties, created_at)
                VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s)
                """,
                (
                    late_event_row[0],
                    late_event_row[1],
                    late_event_row[2],
                    late_event_row[3],
                    late_event_row[4],
                    late_event_row[5],
                    prev_event_max_created_at,
                ),
            )

            # Insert 5 new append-only events via the identity sequence.
            some_user_id = next(iter(mutated_user_ids))
            new_event_ids: set[int] = set()
            for i in range(5):
                cur.execute(
                    """
                    INSERT INTO public.events (user_id, session_id, event_name, event_ts, properties, created_at)
                    VALUES (%s, NULL, 'paywall_viewed', %s, %s::jsonb, %s)
                    RETURNING id
                    """,
                    (
                        some_user_id,
                        new_user_ts + timedelta(seconds=i),
                        '{"paywall_variant":"annual_highlight","source_screen":"home","plan_id":"premium_annual"}',
                        new_user_ts + timedelta(seconds=i + 1),
                    ),
                )
                new_event_ids.add(int(cur.fetchone()[0]))  # type: ignore[index]
            assert len(new_event_ids) == 5

            # Query exact expected counts inside the 10-minute overlap window for users, subscriptions & events.
            cur.execute(
                "SELECT count(*) FROM public.subscriptions WHERE updated_at >= %s",
                (prev_sub_wm - timedelta(minutes=10),),
            )
            expected_sub_delta = int(cur.fetchone()[0])  # type: ignore[index]

            cur.execute(
                "SELECT count(*) FROM public.users WHERE updated_at >= %s",
                (prev_user_wm - timedelta(minutes=10),),
            )
            expected_user_delta = int(cur.fetchone()[0])  # type: ignore[index]

            cur.execute(
                "SELECT count(*), min(id) FROM public.events WHERE id > %s OR created_at >= %s",
                (prev_event_wm, prev_event_max_created_at - timedelta(minutes=10)),
            )
            ev_delta_row = cur.fetchone()
            assert ev_delta_row is not None
            expected_event_delta = int(ev_delta_row[0])
            earliest_overlap_id = int(ev_delta_row[1])
        conn.commit()

    # --- Run 2: Incremental extract ---
    run2_results = {
        r.table: r
        for r in extract_all(
            config,
            batch_id="int_run_002",
            extracted_at=datetime(2026, 12, 1, 2, 0, 0),
        )
    }

    assert run2_results["subscriptions"].rows == expected_sub_delta
    assert run2_results["users"].rows == expected_user_delta
    assert run2_results["events"].rows == expected_event_delta

    # Verify new watermarks advanced cleanly (events HWM did not move backwards on late commit).
    assert to_naive_utc(str(store.get("subscriptions").cursor_value)) == new_sub_ts  # type: ignore[union-attr]
    assert to_naive_utc(str(store.get("users").cursor_value)) == new_user_ts  # type: ignore[union-attr]
    assert int(store.get("events").cursor_value) == prev_event_wm + 5  # type: ignore[union-attr, arg-type]

    # Verify Run 2 landed files contain all mutated IDs, late-commit event X, new events, and flattened JSONB.
    sub_run2 = pq.read_table(run2_results["subscriptions"].destination).to_pylist()
    assert mutated_sub_ids.issubset({r["id"] for r in sub_run2})
    assert all(r["cancel_reason"] == "integration_test" for r in sub_run2 if r["id"] in mutated_sub_ids)

    ev_run2 = pq.read_table(run2_results["events"].destination)
    assert ev_run2.num_rows == expected_event_delta
    ev_run2_rows = ev_run2.to_pylist()
    ev_run2_ids = {r["id"] for r in ev_run2_rows}
    assert new_event_ids.issubset(ev_run2_ids)
    assert late_event_id in ev_run2_ids
    assert all(eid >= earliest_overlap_id for eid in ev_run2_ids)
    new_ev_rows = [r for r in ev_run2_rows if r["id"] in new_event_ids]
    assert {r["paywall_variant"] for r in new_ev_rows} == {"annual_highlight"}
    assert {r["plan_id"] for r in new_ev_rows} == {"premium_annual"}
    assert len(local.list_files("events")) == 2
