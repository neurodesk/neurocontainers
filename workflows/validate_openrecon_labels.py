#!/usr/bin/env python3
"""Validate Neurocontainers OpenRecon labels against the packaging schema."""

from __future__ import annotations

import argparse
import copy
import json
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from jsonschema import Draft7Validator, ValidationError

REPO_ROOT = Path(__file__).resolve().parents[1]
RECIPES_DIR = REPO_ROOT / "recipes"
SCHEMA_PATH = RECIPES_DIR / "OpenReconSchema_1.1.0.json"
VERSION_PLACEHOLDER = "VERSION_WILL_BE_REPLACED_BY_SCRIPT"


def load_json(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def prepare_label_for_validation(label: dict[str, Any]) -> dict[str, Any]:
    """Apply the version substitution performed by OpenRecon packaging."""
    prepared = copy.deepcopy(label)
    general = prepared.get("general", {})
    if general.get("version") == VERSION_PLACEHOLDER:
        general["version"] = "0.0.0"

    regulatory = general.get("regulatory_information", {})
    if regulatory.get("production_identifier") == VERSION_PLACEHOLDER:
        regulatory["production_identifier"] = "0.0.0"
    material_number = regulatory.get("material_number")
    if isinstance(material_number, str):
        regulatory["material_number"] = material_number.replace(
            VERSION_PLACEHOLDER,
            "0.0.0",
        )
    return prepared


def find_labels(recipes_dir: Path = RECIPES_DIR) -> list[Path]:
    return sorted(recipes_dir.glob("*/OpenReconLabel*.json"))


def format_validation_error(error: ValidationError) -> str:
    path = ".".join(str(part) for part in error.path) or "<root>"
    if error.validator == "maxItems":
        return (
            f"{path}: has {len(error.instance)} items; "
            f"maximum is {error.validator_value}"
        )
    return f"{path}: {error.message}"


def validate_packaging_metadata(label: dict[str, Any]) -> list[str]:
    """Validate metadata required by the downstream OpenRecon packager."""
    errors = []
    version = label.get("general", {}).get("version")
    if not isinstance(version, str) or not re.fullmatch(
        r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}", version
    ):
        errors.append("general.version: must be a numeric X.Y.Z scanner version")

    parameters = label.get("parameters", [])
    config_parameters = [
        parameter for parameter in parameters if parameter.get("id") == "config"
    ]
    if len(config_parameters) != 1:
        return errors + [
            (
                "parameters: must contain exactly one parameter with id "
                f'"config"; found {len(config_parameters)}'
            )
        ]

    config_parameter = config_parameters[0]
    if config_parameter.get("type") != "choice":
        errors.append('parameters: parameter "config" must have type "choice"')
    if not config_parameter.get("values"):
        errors.append(
            'parameters: parameter "config" must define at least one choice value'
        )
    return errors


def validate_label(
    label_path: Path,
    schema_path: Path = SCHEMA_PATH,
    *,
    experimental_raw_return: bool = False,
) -> list[str]:
    schema = load_json(schema_path)
    Draft7Validator.check_schema(schema)
    label = prepare_label_for_validation(load_json(label_path))
    reconstruction = label.get("reconstruction", {})
    if not isinstance(reconstruction, dict):
        reconstruction = {}
    if experimental_raw_return and reconstruction.get("injector") == "raw":
        if (
            reconstruction.get("emitter") != "raw"
            or reconstruction.get("content_qualification_type") != "RESEARCH"
        ):
            return [
                "Experimental raw return requires raw emitter and RESEARCH qualification"
            ]
        injector = schema["properties"]["reconstruction"]["properties"]["injector"]
        injector["enum"].append("raw")
    validator = Draft7Validator(schema)
    errors = sorted(validator.iter_errors(label), key=lambda error: list(error.path))
    schema_errors = [format_validation_error(error) for error in errors]
    return schema_errors or validate_packaging_metadata(label)


def validate_labels(
    label_paths: Iterable[Path],
    schema_path: Path = SCHEMA_PATH,
    *,
    experimental_raw_return: bool = False,
) -> dict[Path, list[str]]:
    return {
        path: errors
        for path in label_paths
        if (
            errors := validate_label(
                path, schema_path, experimental_raw_return=experimental_raw_return
            )
        )
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate OpenRecon label files against OpenRecon schema 1.1.0."
    )
    parser.add_argument(
        "labels",
        nargs="*",
        type=Path,
        help="Specific label files to validate; defaults to every recipe label.",
    )
    parser.add_argument(
        "--schema",
        type=Path,
        default=SCHEMA_PATH,
        help="OpenRecon JSON schema path.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=None,
        help="Repository root whose recipes/ directory should be scanned when no labels are passed.",
    )
    parser.add_argument(
        "--experimental-raw-return",
        action="store_true",
        help="Allow research raw-return labels; stock scanner support is not implied.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    recipes_dir = (
        (args.repo_root / "recipes") if args.repo_root is not None else RECIPES_DIR
    )
    labels = args.labels or find_labels(recipes_dir)
    failures = validate_labels(
        labels, args.schema, experimental_raw_return=args.experimental_raw_return
    )
    if failures:
        for path, errors in failures.items():
            print(f"OpenRecon label validation failed: {path}")
            for error in errors:
                print(f"  - {error}")
        return 1

    print(f"Validated {len(labels)} OpenReconLabel.json file(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
