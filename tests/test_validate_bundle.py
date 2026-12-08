"""Tests for the Databricks bundle validator (scripts/validate_bundle.py)."""

from __future__ import annotations

from pathlib import Path

from scripts.validate_bundle import validate_repo

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_repo_bundle_and_workflows_validate() -> None:
    _, errors = validate_repo(REPO_ROOT)
    assert errors == []


def test_validate_bundle_requires_volume_type(tmp_path: Path) -> None:
    (tmp_path / "dbt").mkdir()
    (tmp_path / "dbt" / "dbt_project.yml").write_text("name: product_analytics\n", encoding="utf-8")
    (tmp_path / "dbt" / "profiles.yml").write_text("product_analytics: {}\n", encoding="utf-8")
    (tmp_path / ".github" / "workflows").mkdir(parents=True)
    (tmp_path / ".github" / "workflows" / "ci.yml").write_text("name: CI\n", encoding="utf-8")
    (tmp_path / "resources").mkdir()
    (tmp_path / "databricks.yml").write_text(
        "bundle:\n  name: product_analytics\ninclude:\n  - resources/*.yml\ntargets:\n  free:\n    default: true\n",
        encoding="utf-8",
    )
    resource_file = tmp_path / "resources" / "product_analytics.yml"
    base_resource = (
        "resources:\n"
        "  volumes:\n"
        "    landing:\n"
        "      catalog_name: workspace\n"
        "      schema_name: product_analytics_raw\n"
        "      name: landing\n"
        "{volume_type_line}"
        "  jobs:\n"
        "    dbt_build:\n"
        "      tasks:\n"
        "        - task_key: dbt_build\n"
        "          environment_key: default\n"
        "          dbt_task:\n"
        "            project_directory: ../dbt\n"
        "      environments:\n"
        "        - environment_key: default\n"
        "          spec:\n"
        '            environment_version: "5"\n'
        "            dependencies:\n"
        '              - "dbt-databricks>=1.13.1,<1.14"\n'
        '              - "dbt-core>=1.12.0,<1.13"\n'
    )

    resource_file.write_text(base_resource.format(volume_type_line=""), encoding="utf-8")
    _, missing_errors = validate_repo(tmp_path)
    assert any("volume_type" in e for e in missing_errors)

    resource_file.write_text(base_resource.format(volume_type_line="      volume_type: INVALID\n"), encoding="utf-8")
    _, invalid_errors = validate_repo(tmp_path)
    assert any("volume_type" in e for e in invalid_errors)

    resource_file.write_text(base_resource.format(volume_type_line="      volume_type: MANAGED\n"), encoding="utf-8")
    _, ok_errors = validate_repo(tmp_path)
    assert ok_errors == []
