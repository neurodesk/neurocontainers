#!/usr/bin/env python3
"""Tooling for neurodesk/webapps-backed OpenRecon containers.

Subcommands:
- ``audit``: Classify apps in a ``scanner-catalog.json`` into OpenRecon
  suitability tiers (verifying an Ed25519 signature by default; pass
  ``--allow-unsigned`` explicitly for local offline inspection).
- ``render-label``: Deterministically render ``OpenReconLabel.json`` from a
  recipe's ``openrecon_profile.json`` and validate it against OpenRecon schema 1.1.0.
- ``check-labels``: Verify that every ``recipes/*/openrecon_profile.json`` and
  every consumer of ``macros/openrecon_webapp/neurodocker.yaml`` matches its
  committed ``OpenReconLabel.json``, entrypoint, and pinned descriptor digest.
- ``verify-descriptor``: Verify canonical JSON, layout, archive SHA-256, and
  descriptor SHA-256 of a ``scanner.json`` file or ``.tar.gz`` release archive.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import importlib.util
import json
import re
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from builder.shared_inputs import SharedInputs
from workflows.validate_openrecon_labels import (
    SCHEMA_PATH,
    VERSION_PLACEHOLDER,
    validate_label,
)


def _load_webapp_runtime():
    path = REPO_ROOT / "macros" / "openrecon_webapp" / "openrecon_webapp.py"
    spec = importlib.util.spec_from_file_location("openrecon_webapp", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["openrecon_webapp"] = module
    spec.loader.exec_module(module)
    return module


webapp_rt = _load_webapp_runtime()

# Apps excluded from automated single-volume clinical MR OpenRecon conversion
# even when their scanner.json declares one 3D NIfTI input.
EXCLUDED_APPS: dict[str, str] = {
    "aurora": "requires skull-stripped input on the 240x240x155 SRI24 atlas grid",
    "cardiac-cine": "requires a 4D left-ventricle and myocardium segmentation of the "
    "cine as input, which no bundled model provides",
    "deface": "has the OpenRecon recipe deface, whose adapter checks that the face is "
    "gone, which the generated adapter does not do",
    "fireants": "FireANTs License 1.0 limits redistribution to forks and official "
    "packages; the maintainers have to decide whether a container may include it",
    "gliomoda": "requires skull-stripped input on the 240x240x155 SRI24 atlas grid",
    "laynii": "requires an externally prepared cortical rim segmentation input",
    "openads": "requires a b0 or ADC volume with the DWI, although scanner.json marks "
    "only the DWI as required",
    "vesselcharter": "requires an externally prepared vessel segmentation mask input",
    "seedseg": "covered by the OpenRecon recipe prostatefiducialseg, which runs the same "
    "SeedSeg model",
}

# Existing bespoke OpenRecon recipes that must not be blindly overwritten.
PROTECTED_BESPOKE_OPENRECON: dict[str, str] = {
    "brainqcnet": "bespoke OpenRecon recipe recipes/brainqcnet",
    "musclemap": "bespoke OpenRecon recipe with Dixon/Composing handling",
    "qsmxt": "bespoke multi-echo complex/phase OpenRecon recipe",
    "spinalcordtoolbox": "bespoke OpenRecon recipe recipes/spinalcordtoolbox",
    "synthseg": "bespoke FreeSurfer + Glasser + BrainQuant OpenRecon recipe",
    "topofit": "bespoke OpenRecon recipe recipes/topofit",
    "vesselboost": "bespoke TOF MIP OpenRecon recipe",
    "white-matter-lesions": "bespoke FLAMeS OpenRecon recipe recipes/whitematterlesions",
}

DEFAULT_GTIN = "00860000171212"
DEFAULT_MANUFACTURER_ADDRESS = "Erlangen, Germany"
DEFAULT_MADE_IN = "DE"
DEFAULT_VENDOR = "neurodesk"
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_CONTEXT_VAR_RE = re.compile(r"^\{\{\s*context\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}$")


def verify_signed_scanner_catalog(
    catalog: dict[str, Any],
    signature_record: dict[str, Any],
    public_key_pem: bytes,
    *,
    expected_repository: str = "neurodesk/webapps",
    expected_key_id: str | None = None,
) -> None:
    """Verify an Ed25519-signed neurodesk/webapps scanner-catalog.json."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    from cryptography.hazmat.primitives.serialization import load_pem_public_key

    if not isinstance(catalog, dict) or catalog.get("schemaVersion") != 1:
        raise ValueError("Invalid scanner catalog envelope")
    if catalog.get("repository") != expected_repository:
        raise ValueError(
            f"Catalog repository {catalog.get('repository')!r} != "
            f"{expected_repository!r}"
        )
    cat_key_id = catalog.get("keyId")
    if not isinstance(cat_key_id, str) or not cat_key_id.strip():
        raise ValueError("Scanner catalog keyId must be a non-empty string")
    if expected_key_id is not None and cat_key_id != expected_key_id:
        raise ValueError(
            f"Scanner catalog keyId {cat_key_id!r} != expected {expected_key_id!r}"
        )
    if (
        not isinstance(signature_record, dict)
        or signature_record.get("schemaVersion") != 1
        or signature_record.get("algorithm") != "ed25519"
        or not isinstance(signature_record.get("signature"), str)
        or not signature_record["signature"].strip()
        or not isinstance(signature_record.get("keyId"), str)
        or not signature_record["keyId"].strip()
        or signature_record["keyId"] != cat_key_id
    ):
        raise ValueError("Invalid scanner catalog signature envelope")

    pub = load_pem_public_key(public_key_pem)
    if not isinstance(pub, Ed25519PublicKey):
        raise ValueError("Public key is not an Ed25519 key")
    payload = webapp_rt.canonical_json_bytes(catalog)
    sig_bytes = base64.b64decode(signature_record["signature"], validate=True)
    pub.verify(sig_bytes, payload)

    for app_id, entry in (catalog.get("apps") or {}).items():
        for archive in entry.get("archives") or []:
            desc = archive.get("descriptor")
            webapp_rt.validate_scanner_descriptor(desc)
            if (
                desc["app"] != app_id
                or desc["version"] != archive.get("version")
                or desc["target"] != archive.get("target")
            ):
                raise ValueError(
                    f"{app_id} ({archive.get('target')}): archive metadata disagrees "
                    f"with embedded descriptor identity "
                    f"({desc['app']}@{desc['version']} {desc['target']})"
                )
            actual = webapp_rt.descriptor_sha256(desc)
            if actual != archive.get("descriptorSha256"):
                raise ValueError(
                    f"{app_id} ({archive.get('target')}): descriptorSha256 mismatch"
                )


def _existing_recipes(repo_root: Path) -> tuple[set[str], set[str]]:
    recipes_dir = repo_root / "recipes"
    if not recipes_dir.is_dir():
        return set(), set()
    all_recipes = {path.parent.name for path in recipes_dir.glob("*/build.yaml")}
    # The app can have another name than its recipe, e.g. ants in ants-webapp.
    webapp_recipes = {
        json.loads(path.read_text(encoding="utf-8"))["app"]
        for path in recipes_dir.glob("*/openrecon_profile.json")
    }
    return all_recipes, webapp_recipes


def classify_descriptor_for_openrecon(
    app_id: str,
    archive: dict[str, Any],
    *,
    existing_recipes: set[str] | None = None,
    webapp_recipes: set[str] | None = None,
) -> dict[str, Any]:
    """Classify one linux-x64 scanner catalog archive into OpenRecon eligibility tiers."""
    existing = existing_recipes or set()
    onboarded = webapp_recipes or set()
    desc = archive["descriptor"]
    webapp_rt.validate_scanner_descriptor(desc, expected_target="linux-x64")

    caps = list(desc["invocation"].get("capabilities", []))
    required_inputs = [item for item in desc["inputs"] if item["required"]]
    required_outputs = [out for out in desc["outputs"] if out.get("required", True)]
    reasons: list[str] = []
    notes: list[str] = []
    eligible_for_onboarding = False

    if app_id in PROTECTED_BESPOKE_OPENRECON:
        tier = "protected_bespoke"
        reasons.append(PROTECTED_BESPOKE_OPENRECON[app_id])
    elif app_id in EXCLUDED_APPS:
        tier = "tier_c"
        reasons.append(EXCLUDED_APPS[app_id])
    elif archive.get("modelsIncluded") is False:
        tier = "tier_c"
        reasons.append(
            "archive does not include required models (modelsIncluded=false)"
        )
    elif len(required_inputs) != 1:
        # The profile has to say how each input is recognised in the scans.
        tier = "tier_b"
        reasons.append(
            f"requires {len(required_inputs)} input roles "
            f"({', '.join(item['role'] for item in required_inputs)}); needs "
            f"input.stream {webapp_rt.multi_input.STREAM!r}"
        )
    else:
        cond_reasons: list[str] = []
        is_dwi = webapp_rt.dwi.CAPABILITY in caps
        supported_caps = {"input.json-sidecar"} | (
            {webapp_rt.dwi.CAPABILITY, "input.bval", "input.bvec"}
            if is_dwi
            else {"input.3d-nifti", "output.nifti-grid", "output.qc-report"}
        )
        extra_caps = [cap for cap in caps if cap not in supported_caps]
        if extra_caps:
            cond_reasons.append(f"extra capabilities: {', '.join(extra_caps)}")
        if "input.json-sidecar" in caps and not is_dwi:
            notes.append(
                "reads acquisition parameters from a JSON sidecar; a 4D input needs "
                "input.stream 'multi-frame' with derived options"
            )
        encodings = {"intensity-image", "label-map", "quantitative-map"}
        if is_dwi:
            encodings.add(webapp_rt.dwi.ENCODING)
        resampled = False
        for out in required_outputs:
            if out["encoding"] not in encodings:
                cond_reasons.append(
                    f"output {out['role']!r} uses encoding {out['encoding']!r}"
                )
            if out["gridMode"] == "nifti-grid" and not is_dwi:
                resampled = True
            elif (
                out["gridMode"] != "source-slices" or out["gridCheck"] != "exact-input"
            ):
                cond_reasons.append(
                    f"output {out['role']!r} uses gridMode={out['gridMode']!r}, "
                    f"gridCheck={out['gridCheck']!r}"
                )
        if cond_reasons:
            tier = "tier_b"
            reasons.extend(cond_reasons)
        else:
            tier = "tier_a"
            eligible_for_onboarding = True
            reasons.append(
                f"single required {'4D diffusion' if is_dwi else '3D NIfTI'} input with "
                + (
                    "resampled nifti-grid outputs"
                    if resampled
                    else "exact-input source-slice outputs"
                )
            )

    if app_id in onboarded:
        notes.append(f"onboarded via openrecon_webapp (app {app_id})")
    elif app_id in existing and tier != "protected_bespoke":
        notes.append(f"existing recipe recipes/{app_id} (check for naming collision)")

    return {
        "app": app_id,
        "version": archive["version"],
        "tier": tier,
        "eligible_for_onboarding": eligible_for_onboarding,
        "bytes": archive.get("bytes"),
        "min_free_ram_mib": desc["selfCheck"]["minFreeRamMiB"],
        "capabilities": caps,
        "required_inputs": [item["role"] for item in required_inputs],
        "outputs": [
            f"{out['role']}:{out['encoding']}:{out['gridMode']}"
            for out in desc["outputs"]
        ],
        "reasons": reasons,
        "notes": notes,
    }


def audit_scanner_catalog(
    catalog: dict[str, Any],
    *,
    repo_root: Path = REPO_ROOT,
    signature_verified: bool = False,
) -> dict[str, Any]:
    existing, webapp_recipes = _existing_recipes(repo_root)
    buckets: dict[str, list[dict[str, Any]]] = {
        "tier_a": [],
        "protected_bespoke": [],
        "tier_b": [],
        "tier_c": [],
    }
    for app_id in sorted(catalog.get("apps") or {}):
        entry = catalog["apps"][app_id]
        linux = next(
            (a for a in entry.get("archives", []) if a.get("target") == "linux-x64"),
            None,
        )
        if linux is None:
            continue
        item = classify_descriptor_for_openrecon(
            app_id,
            linux,
            existing_recipes=existing,
            webapp_recipes=webapp_recipes,
        )
        buckets[item["tier"]].append(item)
    return {
        "schemaVersion": 1,
        "signature_verified": signature_verified,
        "counts": {tier: len(items) for tier, items in buckets.items()},
        **buckets,
    }


def render_openrecon_label(profile: dict[str, Any]) -> dict[str, Any]:
    """Deterministically build OpenReconLabel.json from openrecon_profile.json."""
    webapp_rt.validate_profile(profile)
    label_cfg = profile.get("label")
    if not isinstance(label_cfg, dict):
        raise ValueError("openrecon_profile.json requires a 'label' section")

    app_id = profile["config_id"]
    name_en = str(label_cfg["name"])
    info_en = str(label_cfg["information"])
    vendor = str(label_cfg.get("vendor", DEFAULT_VENDOR))
    manufacture_date = str(label_cfg["manufacture_date"])
    min_memory = int(label_cfg["min_required_memory"])
    min_cpu = int(label_cfg["min_count_required_cpu_cores"])
    can_use_gpu = bool(label_cfg.get("can_use_gpu", False))

    parameters: list[dict[str, Any]] = [
        {
            "id": "config",
            "label": {"en": "config"},
            "type": "choice",
            "values": [{"id": app_id, "name": {"en": app_id}}],
            "default": app_id,
            "information": {
                "en": f"Select the {profile['software_name']} MRD server configuration."
            },
        },
        {
            "id": "sendoriginal",
            "label": {"en": "Keep original images"},
            "type": "boolean",
            "default": bool(profile["runtime"].get("send_original_default", True)),
            "information": {
                "en": "Return a restamped copy of the input series before derived outputs."
            },
        },
    ]

    parameters.extend(webapp_rt.multi_input.label_parameters(profile["input"]))

    for opt_name, spec in (profile.get("options") or {}).items():
        if "expose" not in spec:
            continue
        exp = spec["expose"]
        param_type = exp.get("type")
        if param_type not in ("boolean", "choice", "int", "double", "string"):
            raise ValueError(
                f"Exposed option {opt_name!r} requires explicit OpenRecon type "
                "(boolean, choice, int, double, string)"
            )
        param: dict[str, Any] = {
            "id": exp["id"],
            "label": {"en": exp["label"]},
            "type": param_type,
            "default": exp["default"],
        }
        if exp.get("information"):
            param["information"] = {"en": exp["information"]}
        if param_type == "choice":
            values = exp.get("values")
            if not isinstance(values, list) or not values:
                raise ValueError(
                    f"Choice option {opt_name!r} requires non-empty values"
                )
            # Choice ids are strings, also when the CLI option is numeric.
            param["default"] = str(exp["default"])
            param["values"] = [
                {"id": str(v["id"]), "name": {"en": str(v["name"])}} for v in values
            ]
        elif param_type in ("int", "double"):
            param["minimum"] = exp["minimum"]
            param["maximum"] = exp["maximum"]
            if exp.get("unit"):
                param["unit"] = {"en": str(exp["unit"])}
        parameters.append(param)

    if len(parameters) > webapp_rt.MAX_OPENRECON_PARAMETERS:
        raise ValueError(
            f"Generated OpenReconLabel has {len(parameters)} parameters "
            f"(maximum is {webapp_rt.MAX_OPENRECON_PARAMETERS})"
        )

    return {
        "general": {
            "name": {"en": name_en},
            "version": VERSION_PLACEHOLDER,
            "vendor": vendor,
            "information": {"en": info_en},
            "id": app_id,
            "regulatory_information": {
                "device_trade_name": app_id,
                "production_identifier": VERSION_PLACEHOLDER,
                "manufacturer_address": str(
                    label_cfg.get("manufacturer_address", DEFAULT_MANUFACTURER_ADDRESS)
                ),
                "made_in": str(label_cfg.get("made_in", DEFAULT_MADE_IN)),
                "manufacture_date": manufacture_date,
                "material_number": f"{app_id}_{VERSION_PLACEHOLDER}",
                "gtin": str(label_cfg.get("gtin", DEFAULT_GTIN)),
                "udi": (
                    f"(01){label_cfg.get('gtin', DEFAULT_GTIN)}"
                    f"(21){VERSION_PLACEHOLDER}"
                ),
                "safety_advices": str(label_cfg["safety_advices"]),
                "special_operating_instructions": str(
                    label_cfg["special_operating_instructions"]
                ),
                "additional_relevant_information": str(
                    label_cfg.get("additional_relevant_information", "")
                ),
            },
        },
        "reconstruction": {
            "transfer_protocol": {"protocol": "ISMRMRD", "version": "1.4.1"},
            "port": 9002,
            "emitter": "image",
            "injector": "image",
            "can_process_adjustment_data": False,
            "can_use_gpu": can_use_gpu,
            "min_count_required_gpus": int(label_cfg.get("min_count_required_gpus", 0)),
            "min_required_gpu_memory": int(label_cfg.get("min_required_gpu_memory", 0)),
            "min_required_memory": min_memory,
            "min_count_required_cpu_cores": min_cpu,
            "content_qualification_type": "RESEARCH",
        },
        "parameters": parameters,
    }


def validate_rendered_label(label: dict[str, Any]) -> list[str]:
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir) / "OpenReconLabel.json"
        tmp.write_text(f"{json.dumps(label, indent=2)}\n", encoding="utf-8")
        return validate_label(tmp, SCHEMA_PATH)


def _find_env_value(recipe: dict[str, Any], key: str) -> str | None:
    directives = (recipe.get("build") or {}).get("directives") or []
    found: str | None = None

    def _walk(nodes: Any) -> None:
        nonlocal found
        if not isinstance(nodes, list):
            return
        for item in nodes:
            if not isinstance(item, dict):
                continue
            env = item.get("environment")
            if isinstance(env, dict) and key in env:
                found = str(env[key])
            if isinstance(item.get("group"), list):
                _walk(item["group"])

    _walk(directives)
    return found


def check_recipe_webapp_contract(
    repo_root: Path, recipe_name: str, recipe: dict[str, Any]
) -> list[str]:
    """Validate profile, label, entrypoint, and descriptor pin for macro consumers."""
    recipe_dir = repo_root / "recipes" / recipe_name
    profile_path = recipe_dir / "openrecon_profile.json"
    shared = SharedInputs.from_recipe(recipe)
    uses_macro = shared.contains("macros/openrecon_webapp/neurodocker.yaml")
    if not uses_macro and not profile_path.is_file():
        return []

    errors: list[str] = []
    if uses_macro and not profile_path.is_file():
        return [
            f"{recipe_dir.relative_to(repo_root)}: includes macros/openrecon_webapp "
            "but is missing openrecon_profile.json"
        ]
    try:
        profile = json.loads(profile_path.read_text(encoding="utf-8"))
        rendered = render_openrecon_label(profile)
    except Exception as exc:
        return [f"{profile_path.relative_to(repo_root)}: {exc}"]

    schema_errors = validate_rendered_label(rendered)
    if schema_errors:
        errors.extend(
            f"{profile_path.relative_to(repo_root)}: {err}" for err in schema_errors
        )

    label_path = recipe_dir / "OpenReconLabel.json"
    if not label_path.is_file():
        errors.append(
            f"{label_path.relative_to(repo_root)}: missing committed OpenReconLabel.json"
        )
    else:
        committed = json.loads(label_path.read_text(encoding="utf-8"))
        if committed != rendered:
            errors.append(
                f"{label_path.relative_to(repo_root)}: drifted from "
                "openrecon_profile.json; re-run `python3 workflows/openrecon_webapp.py "
                f"render-label {profile_path.relative_to(repo_root)} --write`"
            )

    entrypoint = recipe_dir / f"{profile['config_id']}.py"
    if not entrypoint.is_file():
        errors.append(
            f"{entrypoint.relative_to(repo_root)}: missing OpenRecon server entrypoint "
            f"for config_id={profile['config_id']!r}"
        )

    if uses_macro:
        env_pin = _find_env_value(recipe, webapp_rt.DESCRIPTOR_SHA256_ENV_VAR)
        variables = recipe.get("variables") or {}
        resolved_pin: str | None = None
        if env_pin is not None:
            match = _CONTEXT_VAR_RE.fullmatch(env_pin.strip())
            if match:
                val = variables.get(match.group(1))
                resolved_pin = str(val) if val is not None else None
            else:
                resolved_pin = env_pin.strip()
        prof_pin = profile.get("descriptor_sha256")
        if resolved_pin is not None and not _SHA256_HEX_RE.fullmatch(resolved_pin):
            errors.append(
                f"build.yaml {webapp_rt.DESCRIPTOR_SHA256_ENV_VAR} does not resolve "
                f"to a 64-char hex digest: {resolved_pin!r}"
            )
        if resolved_pin is None and not prof_pin:
            errors.append(
                f"build.yaml must export {webapp_rt.DESCRIPTOR_SHA256_ENV_VAR} "
                "(bound to a pinned 64-char hex variable) for openrecon_webapp recipes"
            )
        if resolved_pin and prof_pin and resolved_pin != prof_pin:
            errors.append(
                f"build.yaml {webapp_rt.DESCRIPTOR_SHA256_ENV_VAR}={resolved_pin!r} "
                f"disagrees with openrecon_profile.json descriptor_sha256={prof_pin!r}"
            )
    return errors


def check_recipe_profiles(repo_root: Path = REPO_ROOT) -> list[str]:
    """Validate every openrecon_webapp consumer and every openrecon_profile.json."""
    import yaml

    errors: list[str] = []
    recipes_dir = repo_root / "recipes"
    if not recipes_dir.is_dir():
        return errors
    for build_path in sorted(recipes_dir.glob("*/build.yaml")):
        recipe_name = build_path.parent.name
        profile_path = build_path.parent / "openrecon_profile.json"
        text = build_path.read_text(encoding="utf-8")
        if "openrecon_webapp" not in text and not profile_path.is_file():
            continue
        recipe = yaml.safe_load(text)
        if isinstance(recipe, dict):
            errors.extend(check_recipe_webapp_contract(repo_root, recipe_name, recipe))
    return errors


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _normalize_tar_member_path(raw_name: str, archive_path: Path) -> PurePosixPath:
    """Validate and normalize a tar member path without stripping unsafe prefixes."""
    if not raw_name or "\\" in raw_name:
        raise ValueError(f"{archive_path}: unsafe archive member path {raw_name!r}")
    if raw_name.startswith("/"):
        raise ValueError(
            f"{archive_path}: archive member uses absolute path {raw_name!r}"
        )
    normalized = raw_name
    while normalized.startswith("./"):
        normalized = normalized[2:]
    normalized = normalized.rstrip("/")
    if not normalized or normalized == ".":
        return PurePosixPath(".")
    cleaned = PurePosixPath(normalized)
    if cleaned.is_absolute() or ".." in cleaned.parts:
        raise ValueError(
            f"{archive_path}: archive member escapes root via {raw_name!r}"
        )
    return cleaned


def verify_descriptor_source(
    path: Path,
    *,
    expected_sha256: str | None = None,
    expected_archive_sha256: str | None = None,
) -> tuple[dict[str, Any], str, str | None]:
    """Verify a scanner.json file or .tar.gz archive (digest, canonical JSON, layout)."""
    if path.suffix == ".json":
        if expected_archive_sha256 is not None:
            raise ValueError(
                "--expected-archive-sha256 only applies to archive files, not .json"
            )
        desc = webapp_rt.load_and_verify_descriptor(
            path, expected_sha256=expected_sha256
        )
        return desc, webapp_rt.descriptor_sha256(desc), None

    if path.name.endswith((".tar.gz", ".tgz")):
        archive_sha = _file_sha256(path)
        if (
            expected_archive_sha256 is not None
            and archive_sha != expected_archive_sha256
        ):
            raise ValueError(
                f"{path}: archive SHA-256 mismatch "
                f"(expected {expected_archive_sha256}, got {archive_sha})"
            )
        with tarfile.open(path, "r:gz") as tar:
            matches = []
            top_entries: set[str] = set()
            top_level_files: list[str] = []
            for member in tar.getmembers():
                cleaned = _normalize_tar_member_path(member.name, path)
                if cleaned == PurePosixPath("."):
                    continue
                top_entries.add(cleaned.parts[0])
                if member.isfile() and len(cleaned.parts) == 1:
                    top_level_files.append(cleaned.as_posix())
                if (
                    member.isfile()
                    and cleaned.name == "scanner.json"
                    and len(cleaned.parts) in (1, 2)
                ):
                    matches.append((member, cleaned))
            if len(matches) != 1:
                raise ValueError(
                    f"{path}: expected exactly 1 scanner.json entry, found "
                    f"{len(matches)}"
                )
            member, cleaned = matches[0]
            extracted = tar.extractfile(member)
            if extracted is None:
                raise ValueError(f"{path}: failed to read scanner.json entry")
            raw = extracted.read()
        parsed = json.loads(raw.decode("utf-8"))
        webapp_rt.validate_scanner_descriptor(parsed, expected_target="linux-x64")
        layout = parsed["archiveLayout"]
        if layout == "flat" and len(cleaned.parts) != 1:
            raise ValueError(
                f"{path}: archiveLayout='flat' requires top-level scanner.json, "
                f"found {cleaned.as_posix()!r}"
            )
        if layout == "single-top-dir":
            if len(cleaned.parts) != 2:
                raise ValueError(
                    f"{path}: archiveLayout='single-top-dir' requires "
                    f"<dir>/scanner.json, found {cleaned.as_posix()!r}"
                )
            if len(top_entries) != 1 or top_level_files:
                raise ValueError(
                    f"{path}: archiveLayout='single-top-dir' requires a single "
                    f"top-level directory with no loose root files; found "
                    f"top entries {sorted(top_entries)!r}"
                )
        if raw != webapp_rt.canonical_json_bytes(parsed):
            raise ValueError(
                f"{path}: embedded scanner.json is not canonical UTF-8 LF JSON"
            )
        digest = hashlib.sha256(raw).hexdigest()
        if expected_sha256 is not None and digest != expected_sha256:
            raise ValueError(
                f"{path}: embedded scanner.json SHA-256 mismatch "
                f"(expected {expected_sha256}, got {digest})"
            )
        return parsed, digest, archive_sha

    raise ValueError(f"Unsupported descriptor source: {path}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "OpenRecon webapp catalog audit, label generator, and descriptor verifier."
        )
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_audit = sub.add_parser(
        "audit", help="Classify scanner-catalog.json apps for OpenRecon."
    )
    p_audit.add_argument("--catalog", type=Path, required=True)
    p_audit.add_argument("--sig", type=Path, default=None)
    p_audit.add_argument("--pub", type=Path, default=None)
    p_audit.add_argument("--key-id", default=None)
    p_audit.add_argument(
        "--allow-unsigned",
        action="store_true",
        help="Explicitly allow offline inspection of an unsigned catalog.",
    )
    p_audit.add_argument("--repo-root", type=Path, default=REPO_ROOT)

    p_render = sub.add_parser(
        "render-label", help="Render OpenReconLabel.json from openrecon_profile.json."
    )
    p_render.add_argument("profile", type=Path)
    p_render.add_argument(
        "--write", action="store_true", help="Write sibling OpenReconLabel.json."
    )

    p_check = sub.add_parser(
        "check-labels",
        help="Validate all openrecon_webapp recipes and check OpenReconLabel drift.",
    )
    p_check.add_argument("--repo-root", type=Path, default=REPO_ROOT)

    p_verify = sub.add_parser(
        "verify-descriptor",
        help="Verify canonical scanner.json file or .tar.gz archive.",
    )
    p_verify.add_argument("source", type=Path)
    p_verify.add_argument("--expected-sha256", default=None)
    p_verify.add_argument("--expected-archive-sha256", default=None)

    args = parser.parse_args(argv)

    if args.command == "audit":
        catalog = json.loads(args.catalog.read_text(encoding="utf-8"))
        signature_verified = False
        if args.sig or args.pub:
            if not (args.sig and args.pub):
                parser.error("--sig and --pub must be supplied together")
            sig = json.loads(args.sig.read_text(encoding="utf-8"))
            verify_signed_scanner_catalog(
                catalog, sig, args.pub.read_bytes(), expected_key_id=args.key_id
            )
            signature_verified = True
        elif not args.allow_unsigned:
            parser.error(
                "audit requires --sig and --pub (or pass --allow-unsigned explicitly)"
            )
        report = audit_scanner_catalog(
            catalog,
            repo_root=args.repo_root,
            signature_verified=signature_verified,
        )
        print(json.dumps(report, indent=2))
        return 0

    if args.command == "render-label":
        profile = json.loads(args.profile.read_text(encoding="utf-8"))
        rendered = render_openrecon_label(profile)
        errors = validate_rendered_label(rendered)
        if errors:
            for err in errors:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        text = f"{json.dumps(rendered, indent=2)}\n"
        if args.write:
            out_path = args.profile.parent / "OpenReconLabel.json"
            out_path.write_text(text, encoding="utf-8")
            print(f"Wrote {out_path}")
        else:
            sys.stdout.write(text)
        return 0

    if args.command == "check-labels":
        errors = check_recipe_profiles(args.repo_root)
        if errors:
            for err in errors:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        print("All OpenRecon webapp profiles and labels are valid and in sync.")
        return 0

    if args.command == "verify-descriptor":
        desc, digest, archive_sha = verify_descriptor_source(
            args.source,
            expected_sha256=args.expected_sha256,
            expected_archive_sha256=args.expected_archive_sha256,
        )
        payload = {
            "app": desc["app"],
            "operation": desc["operation"],
            "version": desc["version"],
            "target": desc["target"],
            "archiveLayout": desc["archiveLayout"],
            "descriptorSha256": digest,
        }
        if archive_sha is not None:
            payload["archiveSha256"] = archive_sha
        print(json.dumps(payload, indent=2))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
