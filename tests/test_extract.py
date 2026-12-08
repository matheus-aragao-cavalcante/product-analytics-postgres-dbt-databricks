"""Unit tests for keyset pagination, incremental overlap/dedup, retries/backoff, and landing writers."""

from __future__ import annotations

import random
import uuid
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import psycopg
import pyarrow.parquet as pq
import pytest
import requests
from databricks.sdk import errors as dbx_errors

from ingestion import retry as retry_mod
from ingestion.extract import _compute_new_watermark, extract_table
from ingestion.landing import LocalLanding, VolumeLanding
from ingestion.postgres_client import PostgresClient, build_page_query
from ingestion.retry import TransientError, retry_with_backoff
from ingestion.schemas import SCHEMAS, hash_email
from ingestion.state import Watermark, WatermarkStore
from tests.conftest import TEST_SALT


class _FakeCursor:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self._rows: list[dict[str, Any]] = []
        self.itersize = 100

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        if sql.strip().upper().startswith("SET TIME ZONE"):
            self._rows = []
            return
        self._rows = self._handler(sql, params or {})

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)


class _FakeConn:
    def __init__(self, handler: Any) -> None:
        self._handler = handler

    def __enter__(self) -> _FakeConn:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def cursor(self, *args: Any, **kwargs: Any) -> _FakeCursor:
        return _FakeCursor(self._handler)

    def commit(self) -> None:
        return None


def _make_user(uid_num: int, updated_at: datetime, *, deleted_at: datetime | None = None) -> dict[str, Any]:
    uid = uuid.UUID(int=uid_num, version=4)
    email = f"runner.{uid_num}@trailmint.example"
    return {
        "id": str(uid),
        "email_sha256": hash_email(email, TEST_SALT),
        "email_domain": "trailmint.example",
        "created_at": datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC),
        "updated_at": updated_at.replace(tzinfo=UTC),
        "country_code": "US",
        "signup_platform": "ios",
        "acquisition_channel": "organic",
        "marketing_opt_in": True,
        "birth_year": 1990,
        "deleted_at": deleted_at.replace(tzinfo=UTC) if deleted_at else None,
    }


def test_keyset_pagination_handles_identical_updated_at_ties(landing_dir: Path, state_dir: Path) -> None:
    """Multiple rows sharing the same updated_at are paginated deterministically via (updated_at, id)."""
    t0 = datetime(2026, 5, 1, 10, 0, 0)
    t1 = datetime(2026, 5, 1, 10, 5, 0)
    all_rows = sorted(
        [
            _make_user(1, t0),
            _make_user(2, t0),
            _make_user(3, t0),
            _make_user(4, t1),
            _make_user(5, t1),
        ],
        key=lambda r: (r["updated_at"], r["id"]),
    )

    executed_calls: list[dict[str, Any]] = []

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        executed_calls.append({"sql": sql, "params": dict(params)})
        limit = params["limit"]
        if "last_ts" in params:
            last_ts = params["last_ts"]
            last_id = params["last_id"]
            filtered = [r for r in all_rows if (r["updated_at"], r["id"]) > (last_ts, last_id)]
        elif "cursor_start" in params:
            filtered = [r for r in all_rows if r["updated_at"] >= params["cursor_start"]]
        else:
            filtered = list(all_rows)
        return filtered[:limit]

    client = PostgresClient(
        "postgresql://test@localhost/db",
        pii_salt=TEST_SALT,
        connect_fn=lambda _dsn: _FakeConn(handler),
    )
    landing = LocalLanding(landing_dir)
    store = WatermarkStore(state_dir)

    res = extract_table(
        client,
        landing,
        store,
        "users",
        batch_size=2,
        batch_id="batch_keyset",
        extracted_at=datetime(2026, 5, 1, 11, 0, 0),
    )
    assert res.rows == 5
    # 5 rows with page size 2 requires 3 pages (2 + 2 + 1).
    assert len(executed_calls) == 3
    assert "last_ts" in executed_calls[1]["params"]
    assert "last_ts" in executed_calls[2]["params"]

    table = pq.read_table(res.destination)
    assert table.schema.equals(SCHEMAS["users"])
    assert table.num_rows == 5
    assert len(set(table.column("id").to_pylist())) == 5
    assert store.get("users") is not None
    assert store.get("users").cursor_value == t1.isoformat()  # type: ignore[union-attr]


def test_events_build_page_query_sql_and_params() -> None:
    overlap = datetime(2026, 6, 1, 7, 50, 0)

    # Full refresh: first page vs later page.
    sql_full_p1, params_full_p1 = build_page_query(
        "events",
        cursor_start=None,
        last_ts=None,
        last_id=None,
        batch_size=100,
        pii_salt=TEST_SALT,
    )
    assert "WHERE" not in sql_full_p1
    assert "ORDER BY id ASC LIMIT %(limit)s" in sql_full_p1
    assert params_full_p1 == {"limit": 100}

    sql_full_p2, params_full_p2 = build_page_query(
        "events",
        cursor_start=None,
        last_ts=None,
        last_id=100,
        batch_size=100,
        pii_salt=TEST_SALT,
    )
    assert "WHERE id > %(last_id)s ORDER BY id ASC LIMIT %(limit)s" in sql_full_p2
    assert params_full_p2 == {"limit": 100, "last_id": 100}

    # Incremental with overlap_start: first page vs later page.
    sql_inc_p1, params_inc_p1 = build_page_query(
        "events",
        cursor_start=500,
        last_ts=None,
        last_id=None,
        batch_size=100,
        pii_salt=TEST_SALT,
        overlap_start=overlap,
    )
    assert "WHERE (id > %(hwm)s OR created_at >= %(overlap_start)s) ORDER BY id ASC LIMIT %(limit)s" in sql_inc_p1
    assert params_inc_p1 == {"limit": 100, "hwm": 500, "overlap_start": overlap.replace(tzinfo=UTC)}

    sql_inc_p2, params_inc_p2 = build_page_query(
        "events",
        cursor_start=500,
        last_ts=None,
        last_id=490,
        batch_size=100,
        pii_salt=TEST_SALT,
        overlap_start=overlap,
    )
    assert (
        "WHERE (id > %(hwm)s OR created_at >= %(overlap_start)s) AND id > %(last_id)s "
        "ORDER BY id ASC LIMIT %(limit)s"
    ) in sql_inc_p2
    assert params_inc_p2 == {
        "limit": 100,
        "hwm": 500,
        "overlap_start": overlap.replace(tzinfo=UTC),
        "last_id": 490,
    }

    # Incremental fallback when max_created_at / overlap_start is None: id > %(hwm)s only.
    sql_fb_p1, params_fb_p1 = build_page_query(
        "events",
        cursor_start=500,
        last_ts=None,
        last_id=None,
        batch_size=100,
        pii_salt=TEST_SALT,
        overlap_start=None,
    )
    assert "WHERE id > %(hwm)s ORDER BY id ASC LIMIT %(limit)s" in sql_fb_p1
    assert "OR created_at" not in sql_fb_p1
    assert params_fb_p1 == {"limit": 100, "hwm": 500}

    sql_fb_p2, params_fb_p2 = build_page_query(
        "events",
        cursor_start=500,
        last_ts=None,
        last_id=600,
        batch_size=100,
        pii_salt=TEST_SALT,
        overlap_start=None,
    )
    assert "WHERE id > %(hwm)s AND id > %(last_id)s ORDER BY id ASC LIMIT %(limit)s" in sql_fb_p2
    assert params_fb_p2 == {"limit": 100, "hwm": 500, "last_id": 600}


def test_compute_new_watermark_is_monotonic_for_events_and_mutable_tables() -> None:
    prev_ev = Watermark(
        table="events",
        cursor_column="id",
        cursor_value=500,
        last_id="500",
        max_created_at="2026-06-01T08:10:00",
        rows_extracted=500,
    )
    # Only a late-committing event with lower id and older created_at is read.
    wm_ev = _compute_new_watermark(
        "events",
        [{"id": 480, "created_at": datetime(2026, 6, 1, 8, 5, 0, tzinfo=UTC)}],
        batch_id="b2",
        extracted_at=datetime(2026, 6, 1, 9, 0, 0),
        previous=prev_ev,
    )
    assert wm_ev.cursor_value == 500
    assert wm_ev.last_id == "500"
    assert wm_ev.max_created_at == "2026-06-01T08:10:00"

    # Mutable table: tail row hard-deleted so only an older row appears in the overlap window.
    prev_users = Watermark(
        table="users",
        cursor_column="updated_at",
        cursor_value="2026-06-01T12:00:00",
        last_id="zzzz",
        rows_extracted=10,
    )
    wm_users = _compute_new_watermark(
        "users",
        [{"id": "aaaa", "updated_at": datetime(2026, 6, 1, 11, 55, 0, tzinfo=UTC)}],
        batch_id="b2",
        extracted_at=datetime(2026, 6, 1, 12, 5, 0),
        previous=prev_users,
    )
    assert wm_users.cursor_value == "2026-06-01T12:00:00"
    assert wm_users.last_id == "zzzz"

    # Same timestamp, lower id also keeps the previous larger (updated_at, id) pair.
    wm_users_tie = _compute_new_watermark(
        "users",
        [{"id": "aaaa", "updated_at": datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)}],
        batch_id="b3",
        extracted_at=datetime(2026, 6, 1, 12, 10, 0),
        previous=prev_users,
    )
    assert wm_users_tie.cursor_value == "2026-06-01T12:00:00"
    assert wm_users_tie.last_id == "zzzz"


def test_events_id_hwm_pagination_and_flattening(landing_dir: Path, state_dir: Path) -> None:
    """Append-only events paginate on id with a created_at overlap window to catch late commits."""
    base = datetime(2026, 6, 1, 8, 0, 0, tzinfo=UTC)
    uid = str(uuid.UUID(int=99, version=4))
    sid = str(uuid.UUID(int=199, version=4))
    db_events = [
        {
            "id": i,
            "user_id": uid,
            "session_id": sid,
            "event_name": "paywall_viewed",
            "event_ts": base + timedelta(seconds=i),
            "workout_type": None,
            "paywall_variant": "annual_highlight",
            "source_screen": "home",
            "plan_id": "premium_annual",
            "properties_json": '{"paywall_variant":"annual_highlight","plan_id":"premium_annual"}',
            "created_at": base + timedelta(seconds=i + 1),
        }
        for i in range(1, 6)
    ]

    def handler(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        rows = sorted(db_events, key=lambda r: r["id"])
        if "hwm" in params:
            hwm = params["hwm"]
            overlap_start = params.get("overlap_start")
            if overlap_start is not None:
                rows = [r for r in rows if r["id"] > hwm or r["created_at"] >= overlap_start]
            else:
                rows = [r for r in rows if r["id"] > hwm]
        if "last_id" in params:
            rows = [r for r in rows if r["id"] > params["last_id"]]
        return rows[: params["limit"]]

    client = PostgresClient(
        "postgresql://test@localhost/db",
        pii_salt=TEST_SALT,
        connect_fn=lambda _d: _FakeConn(handler),
    )
    landing = LocalLanding(landing_dir)
    store = WatermarkStore(state_dir)

    r1 = extract_table(
        client,
        landing,
        store,
        "events",
        batch_size=2,
        batch_id="ev_1",
        extracted_at=datetime(2026, 6, 1, 9, 0, 0),
    )
    assert r1.rows == 5
    wm1 = store.get("events")
    assert wm1 is not None
    assert wm1.cursor_value == 5
    assert wm1.max_created_at == (base + timedelta(seconds=6)).replace(tzinfo=None).isoformat()

    # Second run with no new events re-reads the overlap window and preserves watermark at 5.
    r2 = extract_table(
        client,
        landing,
        store,
        "events",
        batch_size=2,
        batch_id="ev_2",
        extracted_at=datetime(2026, 6, 1, 10, 0, 0),
    )
    assert r2.rows == 5
    assert r2.destination is not None
    wm2 = store.get("events")
    assert wm2 is not None
    assert wm2.cursor_value == 5
    assert wm2.max_created_at == wm1.max_created_at
    assert len(landing.list_files("events")) == 2

    # Late-committing event with id < 5 inside overlap plus 2 new events (> 5).
    db_events.extend(
        [
            {**db_events[0], "id": 0, "created_at": base + timedelta(seconds=6)},
            {**db_events[0], "id": 6, "created_at": base + timedelta(minutes=20)},
            {**db_events[0], "id": 7, "created_at": base + timedelta(minutes=21)},
        ]
    )
    r3 = extract_table(
        client,
        landing,
        store,
        "events",
        batch_size=2,
        batch_id="ev_3",
        extracted_at=datetime(2026, 6, 1, 11, 0, 0),
    )
    assert r3.rows == 8  # late id=0 + 5 overlap rows + new ids 6, 7
    r3_ids = set(pq.read_table(r3.destination).column("id").to_pylist())
    assert {0, 6, 7}.issubset(r3_ids)
    assert store.get("events").cursor_value == 7  # type: ignore[union-attr]
    assert len(landing.list_files("events")) == 3


def test_incremental_overlap_reextracts_window_and_preserves_cdc_ordering(
    landing_dir: Path, state_dir: Path
) -> None:
    """Run 2 re-reads `watermark - 10m`, emitting both overlap rows and updated CDC versions."""
    t_old = datetime(2026, 7, 1, 10, 0, 0)
    t_overlap = datetime(2026, 7, 1, 11, 55, 0)  # within 10 min of 12:00
    t_edge = datetime(2026, 7, 1, 12, 0, 0)
    t_new = datetime(2026, 7, 1, 12, 20, 0)

    db_rows = [
        _make_user(10, t_old),
        _make_user(11, t_overlap),
        _make_user(12, t_edge),
    ]

    def handler(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        rows = sorted(db_rows, key=lambda r: (r["updated_at"], r["id"]))
        if "last_ts" in params:
            rows = [r for r in rows if (r["updated_at"], r["id"]) > (params["last_ts"], params["last_id"])]
        elif "cursor_start" in params:
            rows = [r for r in rows if r["updated_at"] >= params["cursor_start"]]
        return rows[: params["limit"]]

    client = PostgresClient(
        "postgresql://test@localhost/db",
        pii_salt=TEST_SALT,
        connect_fn=lambda _d: _FakeConn(handler),
    )
    landing = LocalLanding(landing_dir)
    store = WatermarkStore(state_dir)

    r1 = extract_table(
        client,
        landing,
        store,
        "users",
        overlap_minutes=10,
        batch_id="b1",
        extracted_at=datetime(2026, 7, 1, 12, 5, 0),
    )
    assert r1.rows == 3

    # Update user 10 (soft delete) and add user 13.
    db_rows[0] = _make_user(10, t_new, deleted_at=t_new)
    db_rows.append(_make_user(13, t_new))

    r2 = extract_table(
        client,
        landing,
        store,
        "users",
        overlap_minutes=10,
        batch_id="b2",
        extracted_at=datetime(2026, 7, 1, 12, 30, 0),
    )
    # Run 2 captures: overlap user 11, overlap user 12, updated user 10, new user 13 = 4 rows.
    assert r2.rows == 4
    assert len(landing.list_files("users")) == 2

    # Verify staging dedup rule (latest updated_at, then _extracted_at) yields exact latest state.
    combined = pq.read_table(landing.table_dir("users")).to_pylist()
    assert len(combined) == 7  # 3 in b1 + 4 in b2
    latest_by_id: dict[str, dict[str, Any]] = {}
    for row in combined:
        uid = row["id"]
        prev = latest_by_id.get(uid)
        if prev is None or (row["updated_at"], row["_extracted_at"]) > (prev["updated_at"], prev["_extracted_at"]):
            latest_by_id[uid] = row

    assert len(latest_by_id) == 4
    user10_id = str(uuid.UUID(int=10, version=4))
    assert latest_by_id[user10_id]["deleted_at"] == t_new
    assert latest_by_id[user10_id]["_batch_id"] == "b2"


def test_retry_with_backoff_retries_429_5xx_and_db_errors() -> None:
    sleeps: list[float] = []
    attempts = {"n": 0}

    def flaky() -> str:
        attempts["n"] += 1
        if attempts["n"] == 1:
            resp = requests.Response()
            resp.status_code = 429
            resp.headers["Retry-After"] = "2.5"
            raise requests.HTTPError("rate limited", response=resp)
        if attempts["n"] == 2:
            raise TransientError("service unavailable", status_code=503)
        if attempts["n"] == 3:
            raise psycopg.OperationalError("connection dropped")
        return "ok"

    result = retry_with_backoff(
        flaky,
        max_retries=4,
        base_delay=0.5,
        sleep_fn=sleeps.append,
        rng=random.Random(7),
    )
    assert result == "ok"
    assert attempts["n"] == 4
    assert len(sleeps) == 3
    # Attempt 1 honored Retry-After=2.5; attempts 2 and 3 used exponential backoff + jitter.
    assert sleeps[0] == 2.5
    assert 1.0 <= sleeps[1] <= 1.5
    assert 2.0 <= sleeps[2] <= 3.0


def test_retry_with_backoff_fails_fast_on_4xx_and_non_transient() -> None:
    sleeps: list[float] = []

    def bad_auth() -> None:
        resp = requests.Response()
        resp.status_code = 401
        raise requests.HTTPError("unauthorized", response=resp)

    with pytest.raises(requests.HTTPError):
        retry_with_backoff(bad_auth, max_retries=3, sleep_fn=sleeps.append)
    assert sleeps == []

    def raise_value_error() -> None:
        raise ValueError("bad input")

    with pytest.raises(ValueError):
        retry_with_backoff(raise_value_error, max_retries=3, sleep_fn=sleeps.append)
    assert sleeps == []


def test_retry_with_backoff_retries_databricks_sdk_errors_and_retry_after_secs() -> None:
    sleeps: list[float] = []
    errors_to_raise: list[BaseException] = [
        dbx_errors.TooManyRequests("slow down", retry_after_secs=4),
        dbx_errors.TemporarilyUnavailable("temporarily unavailable"),
        dbx_errors.InternalError("internal server error"),
    ]
    deadline_cls = getattr(dbx_errors, "DeadlineExceeded", None)
    if isinstance(deadline_cls, type) and issubclass(deadline_cls, BaseException):
        errors_to_raise.append(deadline_cls("deadline exceeded"))

    attempts = {"n": 0}

    def flaky() -> str:
        idx = attempts["n"]
        attempts["n"] += 1
        if idx < len(errors_to_raise):
            raise errors_to_raise[idx]
        return "ok"

    result = retry_with_backoff(
        flaky,
        max_retries=len(errors_to_raise),
        base_delay=0.5,
        sleep_fn=sleeps.append,
        rng=random.Random(3),
    )
    assert result == "ok"
    assert len(sleeps) == len(errors_to_raise)
    assert sleeps[0] == 4.0

    # Non-retryable Databricks SDK error fails fast.
    fast_sleeps: list[float] = []
    with pytest.raises(dbx_errors.NotFound):
        retry_with_backoff(
            lambda: (_ for _ in ()).throw(dbx_errors.NotFound("missing")),
            max_retries=3,
            sleep_fn=fast_sleeps.append,
        )
    assert fast_sleeps == []


def test_retry_after_header_case_insensitive_and_http_date(monkeypatch: pytest.MonkeyPatch) -> None:
    fixed_now = datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)
    monkeypatch.setattr(retry_mod, "_utc_now", lambda: fixed_now)

    # Lowercase plain-dict header with numeric seconds.
    class _FakeResp:
        def __init__(self, status_code: int, headers: dict[str, str]) -> None:
            self.status_code = status_code
            self.headers = headers

    class _FakeHttpErr(RuntimeError):
        def __init__(self, headers: dict[str, str]) -> None:
            super().__init__("rate limited")
            self.response = _FakeResp(429, headers)

    sleeps: list[float] = []
    calls = {"n": 0}
    future_http_date = format_datetime(fixed_now + timedelta(seconds=12), usegmt=True)
    past_http_date = format_datetime(fixed_now - timedelta(seconds=30), usegmt=True)
    errs = [
        _FakeHttpErr({"retry-after": "3.5"}),
        _FakeHttpErr({"RETRY-AFTER": future_http_date}),
        _FakeHttpErr({"Retry-After": past_http_date}),
    ]

    def flaky() -> str:
        idx = calls["n"]
        calls["n"] += 1
        if idx < len(errs):
            raise errs[idx]
        return "done"

    assert retry_with_backoff(flaky, max_retries=4, sleep_fn=sleeps.append) == "done"
    assert sleeps == [3.5, 12.0, 0.0]


def test_volume_landing_state_pull_push_and_missing_remote(tmp_path: Path) -> None:
    remote_files: dict[str, bytes] = {}
    calls: list[tuple[str, str]] = []

    class _FakeFilesApi:
        def create_directory(self, directory: str) -> None:
            calls.append(("create_directory", directory))

        def upload_from(self, file_path: str, source_path: str, *, overwrite: bool = False) -> None:
            assert overwrite is True
            calls.append(("upload_from", file_path))
            remote_files[file_path] = Path(source_path).read_bytes()

        def list_directory_contents(self, directory_path: str) -> Any:
            calls.append(("list_directory_contents", directory_path))
            prefix = directory_path.rstrip("/") + "/"
            matching = [p for p in sorted(remote_files) if p.startswith(prefix)]
            if not matching:
                raise dbx_errors.NotFound("directory does not exist")
            for p in matching:
                yield SimpleNamespace(path=p, name=Path(p).name, is_directory=False)

        def download(self, file_path: str) -> Any:
            calls.append(("download", file_path))
            return SimpleNamespace(contents=BytesIO(remote_files[file_path]))

    class _FakeCurrentUser:
        def me(self) -> Any:
            calls.append(("current_user.me", ""))
            return SimpleNamespace(user_name="tester@example.com")

    class _FakeWorkspaceClient:
        files = _FakeFilesApi()
        current_user = _FakeCurrentUser()

    volume = VolumeLanding(
        catalog="workspace",
        schema="product_analytics",
        client=_FakeWorkspaceClient(),
        max_retries=2,
        base_backoff_seconds=0.001,
    )
    volume.check_credentials()
    assert ("current_user.me", "") in calls

    # Pull on a fresh workspace with no _state directory -> returns empty list without error.
    fresh_state = tmp_path / "fresh_state"
    assert volume.pull_state(fresh_state) == []

    # Create local watermarks, push them to UC Volume, then pull into a new local directory.
    local_store = WatermarkStore(tmp_path / "src_state")
    wm = Watermark(
        table="events",
        cursor_column="id",
        cursor_value=42,
        last_id="42",
        max_created_at="2026-12-01T00:00:00",
        rows_extracted=42,
    )
    local_store.set(wm)

    pushed = volume.push_state(tmp_path / "src_state")
    expected_remote = "/Volumes/workspace/product_analytics_raw/landing/_state/app/events.json"
    assert pushed == [expected_remote]
    assert expected_remote in remote_files

    pulled = volume.pull_state(tmp_path / "dst_state")
    assert pulled == [tmp_path / "dst_state" / "app" / "events.json"]
    restored = WatermarkStore(tmp_path / "dst_state").get("events")
    assert restored == wm


def test_volume_landing_creates_dir_uploads_and_retries_on_503(tmp_path: Path) -> None:
    calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
    flaky_state = {"failed_once": False}

    class _FakeFilesApi:
        def create_directory(self, directory: str) -> None:
            calls.append(("create_directory", (directory,), {}))

        def upload_from(self, file_path: str, source_path: str, *, overwrite: bool = False) -> None:
            calls.append(("upload_from", (file_path, source_path), {"overwrite": overwrite}))
            if not flaky_state["failed_once"]:
                flaky_state["failed_once"] = True
                raise TransientError("transient 503", status_code=503)

    class _FakeWorkspaceClient:
        files = _FakeFilesApi()

    local = LocalLanding(tmp_path / "landing")
    dummy_file = local.file_path("plans", "batch_001")
    dummy_file.parent.mkdir(parents=True, exist_ok=True)
    dummy_file.write_bytes(b"PAR1")

    volume = VolumeLanding(
        catalog="workspace",
        schema="product_analytics",
        client=_FakeWorkspaceClient(),
        max_retries=2,
        base_backoff_seconds=0.001,
    )
    uploaded = volume.upload_local_landing(local)

    expected_dir = "/Volumes/workspace/product_analytics_raw/landing/app/plans"
    expected_path = f"{expected_dir}/batch_001.parquet"
    assert uploaded == {"plans": [expected_path]}
    # Retried once after the simulated 503 -> 2 create_directory + 2 upload_from calls.
    assert [c[0] for c in calls] == ["create_directory", "upload_from", "create_directory", "upload_from"]
    assert calls[-2][1] == (expected_dir,)
    assert calls[-1][1][0] == expected_path
    assert calls[-1][2] == {"overwrite": True}
