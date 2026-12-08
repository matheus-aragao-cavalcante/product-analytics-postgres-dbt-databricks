"""Validate Databricks Declarative Automation Bundle and GitHub Actions workflow YAML.

Checks:
1. Parses ``databricks.yml``, every file matched by its ``include:`` globs, and every
   ``.github/workflows/*.yml`` file with ``yaml.safe_load``.
2. Verifies bundle invariants for Databricks Free Edition:
   - ``bundle.name == "product_analytics"``
   - ``targets.free`` exists and sets no ``mode:``
   - ``resources.catalogs`` is absent
   - every ``resources.volumes`` entry declares ``volume_type`` in {MANAGED, EXTERNAL}
   - every ``dbt_task.project_directory`` resolves (relative to the resource file) to a
     directory containing ``dbt_project.yml``
   - ``dbt/profiles.yml`` exists
   - every ``dbt_task`` environment uses ``environment_version == "5"`` and the pinned dbt-core / dbt-databricks ranges

Usage:
    python scripts/validate_bundle.py [repo_root]
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import yaml

EXPECTED_BUNDLE_NAME = "product_analytics"
EXPECTED_ENV_VERSION = "5"
ALLOWED_VOLUME_TYPES = frozenset({"MANAGED", "EXTERNAL"})
REQUIRED_DBT_PINS = (
    "dbt-databricks>=1.13.1,<1.14",
    "dbt-core>=1.12.0,<1.13",
)


def _load_yaml_mapping(path: Path, repo_root: Path) -> tuple[dict[str, Any] | None, str | None]:
    rel = path.relative_to(repo_root)
    if not path.is_file():
        return None, f"Missing required YAML file: {rel}"
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        return None, f"Invalid YAML in {rel}: {err}"
    if not isinstance(data, dict):
        return None, f"Expected a top-level YAML mapping in {rel}, got {type(data).__name__}"
    return data, None


def _validate_resource_file(path: Path, repo_root: Path) -> tuple[int, list[str]]:
    errors: list[str] = []
    rel = path.relative_to(repo_root)
    data, err = _load_yaml_mapping(path, repo_root)
    if err is not None or data is None:
        return 0, [err or f"Empty YAML in {rel}"]

    resources = data.get("resources")
    if not isinstance(resources, dict):
        return 0, [f"{rel}: missing or invalid 'resources' mapping"]

    if "catalogs" in resources:
        errors.append(f"{rel}: 'resources.catalogs' is not allowed on Databricks Free Edition")

    volumes = resources.get("volumes") or {}
    if not isinstance(volumes, dict):
        errors.append(f"{rel}: 'resources.volumes' must be a mapping")
    else:
        for volume_key, volume in volumes.items():
            volume_type = volume.get("volume_type") if isinstance(volume, dict) else None
            if volume_type not in ALLOWED_VOLUME_TYPES:
                errors.append(
                    f"{rel}: volume '{volume_key}' must declare volume_type as one of "
                    f"{sorted(ALLOWED_VOLUME_TYPES)}, got {volume_type!r}"
                )

    dbt_task_count = 0
    jobs = resources.get("jobs") or {}
    if not isinstance(jobs, dict):
        errors.append(f"{rel}: 'resources.jobs' must be a mapping")
        return 0, errors

    for job_key, job in jobs.items():
        if not isinstance(job, dict):
            errors.append(f"{rel}: job '{job_key}' must be a mapping")
            continue

        envs_by_key: dict[str, dict[str, Any]] = {}
        environments = job.get("environments") or []
        if not isinstance(environments, list):
            errors.append(f"{rel}: job '{job_key}' has non-list 'environments'")
            environments = []
        for env_entry in environments:
            if isinstance(env_entry, dict) and isinstance(env_entry.get("environment_key"), str):
                envs_by_key[env_entry["environment_key"]] = env_entry

        tasks = job.get("tasks") or []
        if not isinstance(tasks, list):
            errors.append(f"{rel}: job '{job_key}' has non-list 'tasks'")
            continue

        for task in tasks:
            if not isinstance(task, dict) or "dbt_task" not in task:
                continue
            dbt_task_count += 1
            task_key = task.get("task_key", "<unnamed>")
            dbt_task = task["dbt_task"]
            if not isinstance(dbt_task, dict):
                errors.append(f"{rel}: job '{job_key}' task '{task_key}' has invalid 'dbt_task'")
                continue

            project_dir_raw = dbt_task.get("project_directory")
            if not isinstance(project_dir_raw, str) or not project_dir_raw.strip():
                errors.append(f"{rel}: job '{job_key}' task '{task_key}' missing 'project_directory'")
            else:
                project_dir = (path.parent / project_dir_raw).resolve()
                if not (project_dir / "dbt_project.yml").is_file():
                    errors.append(
                        f"{rel}: job '{job_key}' task '{task_key}' project_directory "
                        f"'{project_dir_raw}' resolved to '{project_dir}' without dbt_project.yml"
                    )

            env_key = task.get("environment_key")
            if not isinstance(env_key, str) or env_key not in envs_by_key:
                errors.append(
                    f"{rel}: job '{job_key}' task '{task_key}' references unknown environment_key '{env_key}'"
                )
                continue

            spec = envs_by_key[env_key].get("spec")
            if not isinstance(spec, dict):
                errors.append(f"{rel}: job '{job_key}' environment '{env_key}' missing 'spec' mapping")
                continue

            env_version = spec.get("environment_version")
            if env_version != EXPECTED_ENV_VERSION:
                errors.append(
                    f"{rel}: job '{job_key}' environment '{env_key}' must set "
                    f"environment_version to {EXPECTED_ENV_VERSION!r}, got {env_version!r}"
                )

            deps = spec.get("dependencies")
            if not isinstance(deps, list) or not all(isinstance(dep, str) for dep in deps):
                errors.append(
                    f"{rel}: job '{job_key}' environment '{env_key}' must define a list of dependency pins"
                )
            else:
                missing_pins = [pin for pin in REQUIRED_DBT_PINS if pin not in deps]
                if missing_pins:
                    errors.append(
                        f"{rel}: job '{job_key}' environment '{env_key}' missing pinned dbt requirements: "
                        f"{', '.join(missing_pins)}"
                    )

    return dbt_task_count, errors


def validate_repo(repo_root: Path) -> tuple[int, list[str]]:
    errors: list[str] = []
    validated_files = 0

    bundle_path = repo_root / "databricks.yml"
    bundle, err = _load_yaml_mapping(bundle_path, repo_root)
    if err is not None or bundle is None:
        errors.append(err or "Empty databricks.yml")
    else:
        validated_files += 1

        bundle_meta = bundle.get("bundle")
        bundle_name = bundle_meta.get("name") if isinstance(bundle_meta, dict) else None
        if bundle_name != EXPECTED_BUNDLE_NAME:
            errors.append(
                f"databricks.yml: expected bundle.name == {EXPECTED_BUNDLE_NAME!r}, got {bundle_name!r}"
            )

        targets = bundle.get("targets")
        if not isinstance(targets, dict) or "free" not in targets or not isinstance(targets["free"], dict):
            errors.append("databricks.yml: missing 'targets.free' mapping")
        elif "mode" in targets["free"]:
            errors.append("databricks.yml: 'targets.free' must not set 'mode:' (prefixes resource names)")

        includes = bundle.get("include")
        resource_files: list[Path] = []
        if not isinstance(includes, list) or not includes or not all(isinstance(p, str) for p in includes):
            errors.append("databricks.yml: 'include' must be a non-empty list of glob patterns")
        else:
            seen: set[Path] = set()
            for pattern in includes:
                matches = sorted(p for p in repo_root.glob(pattern) if p.is_file())
                if not matches:
                    errors.append(f"databricks.yml: include glob {pattern!r} matched no files")
                for match in matches:
                    if match not in seen:
                        seen.add(match)
                        resource_files.append(match)

        total_dbt_tasks = 0
        for resource_file in resource_files:
            task_count, resource_errors = _validate_resource_file(resource_file, repo_root)
            validated_files += 1
            total_dbt_tasks += task_count
            errors.extend(resource_errors)

        if resource_files and total_dbt_tasks == 0:
            errors.append("databricks.yml: included resource files define no dbt_task")

    profiles_path = repo_root / "dbt" / "profiles.yml"
    if not profiles_path.is_file():
        errors.append("Missing required file: dbt/profiles.yml")

    workflow_files = sorted((repo_root / ".github" / "workflows").glob("*.yml"))
    if not workflow_files:
        errors.append("No workflow files found matching .github/workflows/*.yml")
    for wf_path in workflow_files:
        _, wf_err = _load_yaml_mapping(wf_path, repo_root)
        validated_files += 1
        if wf_err is not None:
            errors.append(wf_err)

    return validated_files, errors


def main() -> int:
    repo_root = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
    validated_files, errors = validate_repo(repo_root)
    if errors:
        for message in errors:
            print(f"FAIL: {message}", file=sys.stderr)
        print(f"Bundle/workflow validation failed with {len(errors)} error(s).", file=sys.stderr)
        return 1
    print(f"Bundle and workflow YAML validated ({validated_files} files checked, 0 errors).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
