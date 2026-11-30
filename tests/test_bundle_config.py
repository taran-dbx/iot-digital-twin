"""Static checks on the DAB (databricks.yml + resources/app.yml) and its docs.

`databricks bundle validate` accepts an env entry that resolves to an empty
string, but `bundle run` then fails with "Must specify environment variable
source using either `value` or `valueFrom`". These tests catch that offline.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
VAR_REF = re.compile(r"\$\{var\.(\w+)\}")
DOC_TABLE = re.compile(
    r"<!-- required-variables:start -->(.*?)<!-- required-variables:end -->", re.S
)


def _bundle_variables() -> dict[str, dict[str, Any]]:
    data = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    return data["variables"]


def _example_overrides() -> dict[str, str]:
    path = ROOT / "deploy" / "variable-overrides.json.example"
    return json.loads(path.read_text(encoding="utf-8"))


def _env_entries() -> list[dict[str, Any]]:
    data = yaml.safe_load((ROOT / "resources" / "app.yml").read_text(encoding="utf-8"))
    return data["resources"]["apps"]["iot_twin"]["config"]["env"]


def _resolve(raw: str, values: dict[str, str]) -> str:
    return VAR_REF.sub(lambda m: values[m.group(1)], raw)


def _effective_values() -> dict[str, str]:
    """Variable defaults overlaid with the example overrides (a realistic deploy)."""
    defaults = {
        name: str(spec["default"])
        for name, spec in _bundle_variables().items()
        if "default" in spec
    }
    return {**defaults, **_example_overrides()}


def test_every_env_entry_resolves_to_a_non_empty_source() -> None:
    values = _effective_values()
    problems: list[str] = []
    for entry in _env_entries():
        name = entry["name"]
        has_value = "value" in entry
        has_source = "value_from" in entry or "valueFrom" in entry
        if has_value == has_source:
            problems.append(f"{name}: needs exactly one of value / value_from")
        elif has_value and not _resolve(str(entry["value"]), values).strip():
            problems.append(f"{name}: resolves to an empty string")
    assert not problems, "; ".join(problems)


def test_env_references_only_declared_variables() -> None:
    declared = set(_bundle_variables())
    text = (ROOT / "resources" / "app.yml").read_text(encoding="utf-8")
    assert set(VAR_REF.findall(text)) <= declared


def test_empty_string_variable_defaults_are_not_declared() -> None:
    empty = [n for n, spec in _bundle_variables().items() if spec.get("default") == ""]
    assert not empty, f"variables defaulting to '' break `bundle run` when used as env: {empty}"


def test_example_overrides_only_name_declared_variables() -> None:
    assert set(_example_overrides()) <= set(_bundle_variables())


def test_deployment_doc_lists_exactly_the_required_variables() -> None:
    required = {name for name, spec in _bundle_variables().items() if "default" not in spec}
    doc = (ROOT / "docs" / "deployment.md").read_text(encoding="utf-8")
    match = DOC_TABLE.search(doc)
    assert match, "docs/deployment.md is missing the required-variables table markers"
    documented = set(re.findall(r"^\|\s*`(\w+)`", match.group(1), re.M))
    assert documented == required, (
        f"missing from docs: {required - documented}; stale in docs: {documented - required}"
    )


def _bundle() -> dict[str, Any]:
    return yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))


def _app_resource() -> dict[str, Any]:
    data = yaml.safe_load((ROOT / "resources" / "app.yml").read_text(encoding="utf-8"))
    return data["resources"]["apps"]["iot_twin"]


def _target_app_permissions(target: str) -> list[dict[str, str]]:
    """Permissions the CLI applies to the app for a target.

    Mirrors the CLI merge order: the app's own list, then the target's
    per-resource override (appended), then the target-level ``permissions``
    (applied to every resource).
    """
    spec = _bundle()["targets"][target]
    override = spec.get("resources", {}).get("apps", {}).get("iot_twin", {})
    return [
        *_app_resource().get("permissions", []),
        *override.get("permissions", []),
        *spec.get("permissions", []),
    ]


def _has(perms: list[dict[str, str]], level: str, key: str, value: str) -> bool:
    return any(p.get("level") == level and p.get(key) == value for p in perms)


def test_prod_app_keeps_viewer_group_can_use() -> None:
    perms = _target_app_permissions("prod")
    assert _has(perms, "CAN_USE", "group_name", "${var.app_users_group}")
    assert _bundle_variables()["app_users_group"]["default"] == "account users"


def test_prod_app_keeps_its_service_principal_can_use() -> None:
    perms = _target_app_permissions("prod")
    assert _has(perms, "CAN_USE", "service_principal_name", "${var.app_service_principal_id}")
    assert "default" not in _bundle_variables()["app_service_principal_id"]


def test_prod_app_grants_admin_group_and_deployer_can_manage() -> None:
    perms = _target_app_permissions("prod")
    assert _has(perms, "CAN_MANAGE", "group_name", "${var.admin_group}")
    assert _has(perms, "CAN_MANAGE", "user_name", "${workspace.current_user.userName}")


def test_dev_app_does_not_grant_a_service_principal() -> None:
    perms = _target_app_permissions("dev")
    assert not any("service_principal_name" in p for p in perms)


def _target_variables(target: str) -> dict[str, Any]:
    data = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    return data["targets"][target].get("variables", {})


def _resolved_compute_size(target: str) -> str:
    values = {
        name: str(spec["default"])
        for name, spec in _bundle_variables().items()
        if "default" in spec
    }
    values.update({k: str(v) for k, v in _target_variables(target).items()})
    return _resolve(_app_resource()["compute_size"], values)


def test_app_compute_size_is_a_variable() -> None:
    assert _app_resource().get("compute_size") == "${var.app_compute_size}"


def test_prod_app_pins_large_compute() -> None:
    assert _resolved_compute_size("prod") == "LARGE"


def test_dev_app_uses_default_medium_compute() -> None:
    assert "app_compute_size" not in _target_variables("dev")
    assert _bundle_variables()["app_compute_size"]["default"] == "MEDIUM"
    assert _resolved_compute_size("dev") == "MEDIUM"
