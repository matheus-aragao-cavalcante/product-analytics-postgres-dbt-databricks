"""Compile the dbt project for the Databricks adapter WITHOUT a Databricks workspace.

Why: CI (and contributors) should prove that every model renders valid Databricks SQL even with no credentials.
The Databricks SQL connector is replaced by an in-memory stub, so dbt renders all Jinja/macros exactly as it would
for `--target databricks`, but no query is ever sent. Introspective queries are disabled (`--no-introspect`),
so `is_incremental()` renders the full-refresh branch.

Usage:
    python scripts/dbx_offline_compile.py [--project-dir dbt] [--profiles-dir dbt] [--target databricks] [extra dbt args]
Then validate the output with:  python scripts/check_databricks_sql.py dbt/target/compiled
"""
from __future__ import annotations

import argparse
import os
import sys

# Dummy connection settings (only used if the real ones are absent). Nothing is ever sent.
for key, value in {
    "DATABRICKS_HOST": "offline-compile.invalid",
    "DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/offline",
    "DATABRICKS_TOKEN": "offline",
}.items():
    os.environ.setdefault(key, value)

import databricks.sql as dbsql  # noqa: E402
import requests  # noqa: E402


class _Anything:
    """Absorbs any attribute access or call (used for metadata calls on the fake connection)."""

    def __getattr__(self, name):
        return _Anything()

    def __call__(self, *args, **kwargs):
        return _Anything()

    def __iter__(self):
        return iter(())

    def __bool__(self):
        return False

    def __str__(self):
        return "offline"

    __repr__ = __str__


class _FakeCursor:
    description = None
    rowcount = -1
    arraysize = 1000

    def __init__(self):
        self.active_result_set = None
        self.query_id = "offline"

    def execute(self, *args, **kwargs):
        return self

    def executemany(self, *args, **kwargs):
        return self

    def fetchall(self):
        return []

    def fetchone(self):
        return None

    def fetchmany(self, *args, **kwargs):
        return []

    def close(self):
        pass

    def cancel(self):
        pass

    def __getattr__(self, name):
        return _Anything()


class _FakeConnection:
    open = True
    session_id = "offline"
    session_id_hex = "offline"

    def cursor(self, *args, **kwargs):
        return _FakeCursor()

    def close(self):
        pass

    def get_session_id_hex(self):
        return "offline"

    def __getattr__(self, name):
        return _Anything()


dbsql.connect = lambda *args, **kwargs: _FakeConnection()

_original_request = requests.Session.request


def _no_network_probe(self, method, url, *args, **kwargs):
    # dbt-databricks probes /.well-known/databricks-config on the host; fail fast instead of retrying.
    if "offline-compile.invalid" in str(url) or ".well-known/databricks-config" in str(url):
        raise requests.ConnectionError("offline compile: network disabled")
    return _original_request(self, method, url, *args, **kwargs)


requests.Session.request = _no_network_probe

from dbt.adapters.sql.connections import SQLConnectionManager  # noqa: E402

_get_thread_connection = SQLConnectionManager.get_thread_connection


def _get_thread_connection_or_open(self):
    try:
        return _get_thread_connection(self)
    except Exception:  # no connection registered for this worker thread
        return self.set_connection_name("offline_compile")


SQLConnectionManager.get_thread_connection = _get_thread_connection_or_open

from dbt.cli.main import dbtRunner  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project-dir", default="dbt")
    parser.add_argument("--profiles-dir", default=None)
    parser.add_argument("--target", default="databricks")
    args, extra = parser.parse_known_args()
    profiles_dir = args.profiles_dir or args.project_dir
    result = dbtRunner().invoke(
        ["compile", "--project-dir", args.project_dir, "--profiles-dir", profiles_dir,
         "--target", args.target, "--no-introspect", *extra]
    )
    print("OFFLINE DATABRICKS COMPILE:", "SUCCESS" if result.success else f"FAILED ({result.exception})")
    return 0 if result.success else 1


if __name__ == "__main__":
    sys.exit(main())
