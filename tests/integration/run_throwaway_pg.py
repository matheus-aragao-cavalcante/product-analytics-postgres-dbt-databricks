"""Run the PostgreSQL integration test suite against a throwaway local cluster.

Spins up an isolated, temporary PostgreSQL cluster on a non-default port (default 55433;
port 5432 is explicitly refused so any host PostgreSQL service is never touched), creates
the ``trailmint`` database, runs ``python -m pytest -q tests/integration`` with ``PG_DSN``
pointing at the throwaway cluster, and ALWAYS stops and deletes the cluster in a ``finally``
block.

Usage:
    # Windows (PowerShell), pointing to PostgreSQL 17 binaries:
    .venv/Scripts/python.exe tests/integration/run_throwaway_pg.py \\
        --pg-bin "C:/Program Files/PostgreSQL/17/bin" --port 55433

    # Linux / macOS (when initdb, pg_ctl, and createdb are on PATH or PG_BIN):
    .venv/bin/python tests/integration/run_throwaway_pg.py --port 55433
"""

from __future__ import annotations

import argparse
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
FORBIDDEN_PORT = 5432
DEFAULT_PORT = 55433
DB_NAME = "trailmint"
REQUIRED_BINARIES: tuple[str, ...] = ("initdb", "pg_ctl", "createdb")
_PG_OVERRIDE_ENV_VARS: tuple[str, ...] = (
    "PGHOST",
    "PGHOSTADDR",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGPASSFILE",
    "PGSERVICE",
    "PGDATA",
)


def validate_port(port: int) -> int:
    """Reject port 5432 and out-of-range TCP ports."""
    if port == FORBIDDEN_PORT:
        raise ValueError(
            "Refusing port 5432 to avoid touching any host PostgreSQL service. "
            f"Choose a throwaway port such as {DEFAULT_PORT}."
        )
    if not (1024 <= port <= 65535):
        raise ValueError(f"Port must be between 1024 and 65535 (got {port}).")
    return port


def resolve_pg_binaries(
    pg_bin: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
    is_windows: bool | None = None,
) -> dict[str, Path]:
    """Resolve initdb, pg_ctl, and createdb from --pg-bin, PG_BIN env var, or PATH."""
    effective_env = os.environ if env is None else env
    windows = (os.name == "nt") if is_windows is None else is_windows
    suffix = ".exe" if windows else ""

    explicit_dir = str(pg_bin).strip() if pg_bin is not None else effective_env.get("PG_BIN", "").strip()
    resolved: dict[str, Path] = {}

    if explicit_dir:
        bin_dir = Path(explicit_dir)
        for name in REQUIRED_BINARIES:
            candidate = bin_dir / f"{name}{suffix}"
            if not candidate.is_file():
                raise FileNotFoundError(
                    f"PostgreSQL binary '{candidate}' not found. Pass --pg-bin or set PG_BIN "
                    '(Windows example: "C:/Program Files/PostgreSQL/17/bin").'
                )
            resolved[name] = candidate
        return resolved

    missing: list[str] = []
    for name in REQUIRED_BINARIES:
        found = shutil.which(f"{name}{suffix}")
        if found is None:
            missing.append(f"{name}{suffix}")
        else:
            resolved[name] = Path(found)

    if missing:
        raise FileNotFoundError(
            f"PostgreSQL binaries not found on PATH: {', '.join(missing)}. "
            'Pass --pg-bin or set PG_BIN (Windows example: "C:/Program Files/PostgreSQL/17/bin").'
        )
    return resolved


def _clean_pg_env() -> dict[str, str]:
    """Copy the current environment without stray libpq PG* variables."""
    env = os.environ.copy()
    for var in _PG_OVERRIDE_ENV_VARS:
        env.pop(var, None)
    return env


def _validate_scratch_dir(scratch_dir: Path) -> Path:
    resolved = scratch_dir.resolve()
    unsafe = {resolved.parent, Path.home().resolve(), REPO_ROOT.resolve(), Path.cwd().resolve()}
    if resolved in unsafe:
        raise ValueError(
            f"Refusing unsafe --scratch-dir '{resolved}' because it would be deleted on cleanup."
        )
    return resolved


def _remove_tree_with_retries(path: Path, *, attempts: int = 6, delay_seconds: float = 0.25) -> None:
    """Remove scratch directory, retrying briefly on Windows for lingering file handles."""
    if not path.exists():
        return
    last_exc: OSError | None = None
    for attempt in range(attempts):
        try:
            shutil.rmtree(path)
            return
        except OSError as exc:
            last_exc = exc
            if attempt + 1 < attempts:
                time.sleep(delay_seconds)
    if last_exc is not None:
        raise last_exc


def _read_log_tail(log_path: Path, max_lines: int = 40) -> str:
    if not log_path.is_file():
        return "(no postgres log file written)"
    lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(lines[-max_lines:])


def run_integration_against_throwaway_pg(
    *,
    scratch_dir: str | Path | None = None,
    pg_bin: str | Path | None = None,
    port: int = DEFAULT_PORT,
) -> int:
    """Start a throwaway PostgreSQL cluster, run integration pytest, and always clean up."""
    validate_port(port)
    bins = resolve_pg_binaries(pg_bin)

    if scratch_dir is not None:
        work_dir = _validate_scratch_dir(Path(scratch_dir))
        work_dir.mkdir(parents=True, exist_ok=True)
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="trailmint_pg_")).resolve()

    pgdata = work_dir / "pgtest"
    logfile = work_dir / "postgres.log"
    if pgdata.exists():
        raise FileExistsError(
            f"Throwaway data directory already exists: '{pgdata}'. Remove it or choose another dir."
        )

    pg_env = _clean_pg_env()
    cluster_started = False

    try:
        # 1. Initialize throwaway UTF-8 cluster with local trust authentication.
        init_proc = subprocess.run(
            [str(bins["initdb"]), "-D", str(pgdata), "-U", "postgres", "-A", "trust", "-E", "UTF8"],
            env=pg_env,
            capture_output=True,
            text=True,
            check=False,
        )
        if init_proc.returncode != 0:
            print(init_proc.stdout, file=sys.stderr)
            print(init_proc.stderr, file=sys.stderr)
            raise RuntimeError(f"initdb failed with exit code {init_proc.returncode}")

        # 2. Start PostgreSQL on the throwaway port; avoid inheriting pipes from postgres daemon.
        pg_opts = f"-p {port}" if os.name == "nt" else f"-p {port} -k {shlex.quote(str(work_dir))}"
        start_proc = subprocess.run(
            [str(bins["pg_ctl"]), "-D", str(pgdata), "-l", str(logfile), "-o", pg_opts, "-w", "start"],
            env=pg_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
            timeout=60,
        )
        if start_proc.returncode != 0:
            log_tail = _read_log_tail(logfile)
            print(f"pg_ctl start failed (exit {start_proc.returncode}). Log tail:\n{log_tail}", file=sys.stderr)
            raise RuntimeError(f"pg_ctl start failed with exit code {start_proc.returncode}")
        cluster_started = True

        # 3. Create the test database over loopback TCP on the throwaway port.
        create_proc = subprocess.run(
            [str(bins["createdb"]), "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", DB_NAME],
            env=pg_env,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        if create_proc.returncode != 0:
            print(create_proc.stdout, file=sys.stderr)
            print(create_proc.stderr, file=sys.stderr)
            raise RuntimeError(f"createdb {DB_NAME} failed with exit code {create_proc.returncode}")

        # 4. Execute the integration test suite with PG_DSN set to the throwaway cluster.
        pytest_env = os.environ.copy()
        pytest_env["PG_DSN"] = f"postgresql://postgres@127.0.0.1:{port}/{DB_NAME}"
        pytest_proc = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "tests/integration"],
            cwd=str(REPO_ROOT),
            env=pytest_env,
            check=False,
        )
        return int(pytest_proc.returncode)
    finally:
        if cluster_started:
            subprocess.run(
                [str(bins["pg_ctl"]), "-D", str(pgdata), "-m", "fast", "-w", "stop"],
                env=pg_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=30,
            )
        _remove_tree_with_retries(work_dir)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python tests/integration/run_throwaway_pg.py",
        description="Start a throwaway local PostgreSQL cluster, run tests/integration, and tear it down.",
    )
    parser.add_argument(
        "--scratch-dir",
        default=None,
        help="Temporary directory that will hold pgtest/ and postgres.log (deleted in finally).",
    )
    parser.add_argument(
        "--pg-bin",
        default=None,
        help='Directory containing initdb, pg_ctl, and createdb (falls back to PG_BIN env var or PATH; '
        'Windows example: "C:/Program Files/PostgreSQL/17/bin").',
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"Loopback port for the throwaway cluster (default: {DEFAULT_PORT}; port 5432 is refused).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return run_integration_against_throwaway_pg(
            scratch_dir=args.scratch_dir,
            pg_bin=args.pg_bin,
            port=args.port,
        )
    except (ValueError, FileNotFoundError, FileExistsError, RuntimeError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
