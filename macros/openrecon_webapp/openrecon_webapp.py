#!/usr/bin/env python3
"""Declarative OpenRecon image-to-image adapter for neurodesk/webapps CLIs.

Consumes the canonical ``scanner.json`` embedded inside a verified
``neurodesk/webapps`` Linux x64 CLI archive together with a small,
human-reviewed ``openrecon_profile.json`` that encodes Siemens OpenRecon
delivery policy (exposed parameters, product tokens, timeouts, and safety
limits).
"""

from __future__ import annotations

import copy
import hashlib
import importlib
import importlib.util
import json
import logging
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:
    import nibabel as nib
except ImportError:  # pragma: no cover - minimal host validation env without nibabel
    nib = None  # type: ignore[assignment]

try:
    import numpy as np
except ImportError:  # pragma: no cover - minimal host validation env without numpy
    np = None  # type: ignore[assignment]

try:
    import constants
except ImportError:  # pragma: no cover - host unit tests without MRD server

    class _FallbackConstants:
        MRD_LOGGING_INFO = "INFO"
        MRD_LOGGING_WARNING = "WARNING"
        MRD_LOGGING_ERROR = "ERROR"

    constants = _FallbackConstants()  # type: ignore[assignment]

try:
    import ismrmrd
except ImportError:  # pragma: no cover - host unit tests without C++ ismrmrd
    ismrmrd = None  # type: ignore[assignment]

try:
    import mrdhelper
except ImportError:  # pragma: no cover - host unit tests without MRD server
    mrdhelper = None  # type: ignore[assignment]


def _load_helper(name: str, source_dir: str):
    """Import a helper installed beside this file, or from its macro directory."""
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name != name:
            raise
    helper_path = Path(__file__).resolve().parents[1] / source_dir / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, helper_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load {name} from {helper_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


openrecon_metadata = _load_helper("openrecon_metadata", "openrecon")
grid_qc = _load_helper("grid_qc", "openrecon_webapp")
qmr = _load_helper("qmr", "openrecon_webapp")
dwi = _load_helper("dwi", "openrecon_webapp")
multi_input = _load_helper("multi_input", "openrecon_webapp")
HELPER_MODULES = (grid_qc, qmr, dwi, multi_input)

SCANNER_DESCRIPTOR_SCHEMA_VERSION = 1
PROFILE_SCHEMA_VERSION = 1
SEND_CHUNK_SIZE = 64
MAX_OPENRECON_PARAMETERS = 14
# Longest invocation.timeoutSecs in the neurodesk/webapps scanner catalog.
MAX_TIMEOUT_SECONDS = 3600
DESCRIPTOR_SHA256_ENV_VAR = "OPENRECON_DESCRIPTOR_SHA256"
DEFAULT_RESEARCH_WARNING = (
    "RESEARCH ONLY - NOT FOR DIAGNOSTIC USE; REVIEW OUTPUTS BEFORE USE"
)
LABEL_INTEGRAL_TOLERANCE = 1e-3

_SAFE_ID_RE = re.compile(r"^[a-z][a-z0-9-]*$")
_SAFE_FIELD_RE = re.compile(r"^[a-z][a-zA-Z0-9_-]*$")
_SAFE_REL_PATH_RE = re.compile(r"^(?![/\\])(?!.*(?:^|/)\.\.(?:/|$))[A-Za-z0-9._/-]+$")
_OPENRECON_PARAM_ID_RE = re.compile(r"^[A-Za-z0-9]+$")
_PRODUCT_TOKEN_RE = re.compile(r"^[A-Z0-9_]{1,16}$")
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
_PLACEHOLDER_RE = re.compile(r"\{([^{}]+)\}")
_VALID_PLACEHOLDER_RE = re.compile(
    r"^(?:input:[a-z][a-zA-Z0-9_-]*|output_dir|output_file|report|"
    r"opt:[a-z][a-zA-Z0-9_-]*|threads)$"
)
_REPORT_FLAG_RE = re.compile(r"^--[a-z][a-z0-9-]*$")
_ALLOWED_DESCRIPTOR_KEYS = frozenset(
    {
        "schemaVersion",
        "app",
        "operation",
        "version",
        "target",
        "executable",
        "archiveLayout",
        "displayName",
        "description",
        "notices",
        "selfCheck",
        "invocation",
        "inputs",
        "options",
        "outputs",
    }
)
_VALID_ENCODINGS = frozenset(
    {"intensity-image", "label-map", "quantitative-map", "dwi-4d", "qc-report"}
)
_VALID_GRID_MODES = frozenset({"source-slices", "nifti-grid", "none"})
_VALID_GRID_CHECKS = frozenset({"exact-input", "none"})
_VALID_LAYOUTS = frozenset({"single-top-dir", "flat"})
_VALID_CAPABILITIES = frozenset(
    {
        "input.3d-nifti",
        "input.4d-dwi",
        "input.bval",
        "input.bvec",
        "input.json-sidecar",
        "output.nifti-grid",
        "output.qc-report",
    }
)
MULTI_FRAME_STREAM = "multi-frame"
_SUPPORTED_STREAMS = frozenset(
    {
        "single-magnitude-volume",
        dwi.STREAM,
        MULTI_FRAME_STREAM,
        multi_input.STREAM,
    }
)
_SUPPORTED_DELIVERIES = grid_qc.DELIVERIES | {
    "source-image",
    "source-label",
    "source-quantitative",
    dwi.DELIVERY,
}
_SUPPORTED_SOURCE_INT_DTYPES = (
    frozenset(
        {
            np.dtype(np.int8),
            np.dtype(np.uint8),
            np.dtype(np.int16),
            np.dtype(np.uint16),
            np.dtype(np.int32),
            np.dtype(np.uint32),
        }
    )
    if np is not None
    else frozenset()
)
_SUPPORTED_SOURCE_FLOAT_DTYPES = (
    frozenset(
        {
            np.dtype(np.float32),
            np.dtype(np.float64),
        }
    )
    if np is not None
    else frozenset()
)
_NIFTI_EXTENSIONS = (".nii.gz", ".nii")


@dataclass(frozen=True)
class PreparedVolume:
    group_key: tuple[int, str, int, int, int, int, int, int]
    sources: list[Any]
    volume_xyz: np.ndarray
    affine: np.ndarray
    is_explicit_3d: bool


class WebappCliError(RuntimeError):
    """Raised when the wrapped neurodesk/webapps CLI fails or times out."""

    def __init__(self, message: str, returncode: int | None = None):
        super().__init__(message)
        self.returncode = returncode


def _canonical_sort(node: Any) -> Any:
    if isinstance(node, list):
        return [_canonical_sort(item) for item in node]
    if isinstance(node, dict):
        return {key: _canonical_sort(node[key]) for key in sorted(node)}
    return node


def canonical_json_bytes(value: Any) -> bytes:
    """Serialize JSON identically to neurodesk/webapps canonicalJsonBytes."""
    rendered = json.dumps(
        _canonical_sort(value),
        indent=2,
        ensure_ascii=False,
        separators=(",", ": "),
    )
    return f"{rendered}\n".encode("utf-8")


def descriptor_sha256(descriptor: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json_bytes(descriptor)).hexdigest()


def _assert_safe_arg_token(
    token: Any, where: str, input_roles: set[str], option_names: set[str]
) -> None:
    if not isinstance(token, str) or not token:
        raise ValueError(f"{where}: argv token must be a non-empty string")
    stripped = token
    for match in _PLACEHOLDER_RE.finditer(token):
        key = match.group(1)
        if not _VALID_PLACEHOLDER_RE.fullmatch(key):
            raise ValueError(f"{where}: disallowed placeholder {{{key}}}")
        if key.startswith("input:"):
            role = key.removeprefix("input:")
            if role not in input_roles:
                raise ValueError(f"{where}: unknown input placeholder {{{key}}}")
        elif key.startswith("opt:"):
            name = key.removeprefix("opt:")
            if name not in option_names:
                raise ValueError(f"{where}: unknown option placeholder {{{key}}}")
        stripped = stripped.replace(match.group(0), "")
    if "{" in stripped or "}" in stripped:
        raise ValueError(f"{where}: unbalanced braces in token {token!r}")


def validate_scanner_descriptor(
    descriptor: Any, *, expected_target: str | None = None
) -> dict[str, Any]:
    """Validate a schemaVersion 1 scanner.json descriptor."""
    if not isinstance(descriptor, dict):
        raise ValueError("scanner.json: must be a JSON object")
    unexpected = sorted(set(descriptor) - _ALLOWED_DESCRIPTOR_KEYS)
    if unexpected:
        raise ValueError(f"scanner.json: unexpected top-level field(s): {unexpected}")
    if descriptor.get("schemaVersion") != SCANNER_DESCRIPTOR_SCHEMA_VERSION:
        raise ValueError(
            f"scanner.json: unsupported schemaVersion "
            f"{descriptor.get('schemaVersion')!r}"
        )
    if not _SAFE_ID_RE.fullmatch(str(descriptor.get("app", ""))):
        raise ValueError(f"scanner.json: invalid app id {descriptor.get('app')!r}")
    if not _SAFE_ID_RE.fullmatch(str(descriptor.get("operation", ""))):
        raise ValueError(
            f"scanner.json: invalid operation {descriptor.get('operation')!r}"
        )
    if not _VERSION_RE.fullmatch(str(descriptor.get("version", ""))):
        raise ValueError(f"scanner.json: invalid version {descriptor.get('version')!r}")
    target = descriptor.get("target")
    if target not in ("linux-x64", "windows-x64", "macos-arm64"):
        raise ValueError(f"scanner.json: unsupported target {target!r}")
    if expected_target is not None and target != expected_target:
        raise ValueError(
            f"scanner.json: target {target!r} does not match expected "
            f"{expected_target!r}"
        )
    executable = descriptor.get("executable", "")
    if (
        not isinstance(executable, str)
        or not _SAFE_REL_PATH_RE.fullmatch(executable)
        or "\\" in executable
    ):
        raise ValueError(f"scanner.json: unsafe executable path {executable!r}")
    if descriptor.get("archiveLayout") not in _VALID_LAYOUTS:
        raise ValueError(
            f"scanner.json: invalid archiveLayout {descriptor.get('archiveLayout')!r}"
        )
    for key in ("displayName", "description"):
        if not isinstance(descriptor.get(key), str) or not descriptor[key].strip():
            raise ValueError(f"scanner.json: missing {key}")
    notices = descriptor.get("notices")
    if not isinstance(notices, list) or not all(
        isinstance(item, str) and _SAFE_REL_PATH_RE.fullmatch(item) and "\\" not in item
        for item in notices
    ):
        raise ValueError("scanner.json: notices must be safe relative paths")

    sc = descriptor.get("selfCheck")
    if (
        not isinstance(sc, dict)
        or not isinstance(sc.get("args"), list)
        or not sc["args"]
        or not all(isinstance(arg, str) and arg for arg in sc["args"])
        or isinstance(sc.get("minFreeRamMiB"), bool)
        or not isinstance(sc.get("minFreeRamMiB"), int)
        or sc["minFreeRamMiB"] <= 0
    ):
        raise ValueError("scanner.json: invalid selfCheck block")

    inputs = descriptor.get("inputs")
    if not isinstance(inputs, list) or not inputs:
        raise ValueError("scanner.json: inputs must be non-empty")
    input_roles: set[str] = set()
    for entry in inputs:
        if not isinstance(entry, dict):
            raise ValueError("scanner.json: input entry must be an object")
        role = entry.get("role", "")
        if not isinstance(role, str) or not _SAFE_FIELD_RE.fullmatch(role):
            raise ValueError(f"scanner.json: invalid input role {role!r}")
        if role in input_roles:
            raise ValueError(f"scanner.json: duplicate input role {role!r}")
        if not isinstance(entry.get("required"), bool):
            raise ValueError(f"scanner.json: input {role!r} requires boolean required")
        input_roles.add(role)

    options = descriptor.get("options", [])
    if not isinstance(options, list):
        raise ValueError("scanner.json: options must be a list")
    option_names: set[str] = set()
    for opt in options:
        if not isinstance(opt, dict):
            raise ValueError("scanner.json: option entry must be an object")
        name = opt.get("name", "")
        if not isinstance(name, str) or not _SAFE_FIELD_RE.fullmatch(name):
            raise ValueError(f"scanner.json: invalid option name {name!r}")
        if name in option_names:
            raise ValueError(f"scanner.json: duplicate option {name!r}")
        if opt.get("type") not in ("string", "number", "integer", "boolean"):
            raise ValueError(
                f"scanner.json: option {name!r} has unsupported type "
                f"{opt.get('type')!r}"
            )
        option_names.add(name)

    outputs = descriptor.get("outputs")
    if not isinstance(outputs, list) or not outputs:
        raise ValueError("scanner.json: outputs must be non-empty")
    output_roles: set[str] = set()
    for out in outputs:
        if not isinstance(out, dict):
            raise ValueError("scanner.json: output entry must be an object")
        role = out.get("role", "")
        if not isinstance(role, str) or not _SAFE_FIELD_RE.fullmatch(role):
            raise ValueError(f"scanner.json: invalid output role {role!r}")
        if role in output_roles:
            raise ValueError(f"scanner.json: duplicate output role {role!r}")
        if out.get("encoding") not in _VALID_ENCODINGS:
            raise ValueError(
                f"scanner.json: invalid output encoding {out.get('encoding')!r}"
            )
        if out.get("gridMode") not in _VALID_GRID_MODES:
            raise ValueError(f"scanner.json: invalid gridMode {out.get('gridMode')!r}")
        if out.get("gridCheck") not in _VALID_GRID_CHECKS:
            raise ValueError(
                f"scanner.json: invalid gridCheck {out.get('gridCheck')!r}"
            )
        output_roles.add(role)

    inv = descriptor.get("invocation")
    if (
        not isinstance(inv, dict)
        or not isinstance(inv.get("args"), list)
        or not inv["args"]
    ):
        raise ValueError("scanner.json: invocation.args must be non-empty")
    for token in inv["args"]:
        _assert_safe_arg_token(token, "invocation.args", input_roles, option_names)
    for role, tokens in (inv.get("optionalArgs") or {}).items():
        if role not in input_roles:
            raise ValueError(f"invocation.optionalArgs: unknown input role {role!r}")
        if not isinstance(tokens, list) or not tokens:
            raise ValueError(f"invocation.optionalArgs.{role}: must be non-empty")
        for token in tokens:
            _assert_safe_arg_token(
                token, f"invocation.optionalArgs.{role}", input_roles, option_names
            )
    for name, spec in (inv.get("optionArgs") or {}).items():
        if name not in option_names:
            raise ValueError(f"invocation.optionArgs: unknown option {name!r}")
        if isinstance(spec, list):
            for token in spec:
                _assert_safe_arg_token(
                    token, f"invocation.optionArgs.{name}", input_roles, option_names
                )
        elif isinstance(spec, dict):
            for branch in ("true", "false"):
                if branch in spec and spec[branch] is not None:
                    if not isinstance(spec[branch], list):
                        raise ValueError(
                            f"invocation.optionArgs.{name}.{branch}: must be a list"
                        )
                    for token in spec[branch]:
                        _assert_safe_arg_token(
                            token,
                            f"invocation.optionArgs.{name}.{branch}",
                            input_roles,
                            option_names,
                        )
        else:
            raise ValueError(f"invocation.optionArgs.{name}: invalid template")
    timeout = inv.get("timeoutSecs")
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, int)
        or not (1 <= timeout <= 86400)
    ):
        raise ValueError("scanner.json: invocation.timeoutSecs must be in 1..86400")
    caps = inv.get("capabilities")
    if not isinstance(caps, list) or not all(
        cap in _VALID_CAPABILITIES for cap in caps
    ):
        raise ValueError("scanner.json: invalid invocation.capabilities")
    report_flag = inv.get("reportFlag")
    if not isinstance(report_flag, str) or not _REPORT_FLAG_RE.fullmatch(report_flag):
        raise ValueError(f"scanner.json: invalid reportFlag {report_flag!r}")
    return descriptor


def load_and_verify_descriptor(
    descriptor_path: Path,
    *,
    expected_sha256: str | None = None,
    expected_target: str = "linux-x64",
    expected_app: str | None = None,
    expected_operation: str | None = None,
) -> dict[str, Any]:
    """Read, validate, and verify the canonical SHA-256 of an embedded scanner.json."""
    raw = descriptor_path.read_bytes()
    parsed = json.loads(raw.decode("utf-8"))
    validate_scanner_descriptor(parsed, expected_target=expected_target)
    canonical = canonical_json_bytes(parsed)
    if raw != canonical:
        raise ValueError(
            f"{descriptor_path}: embedded scanner.json is not canonical UTF-8 LF JSON"
        )
    actual_sha = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None and actual_sha != expected_sha256:
        raise ValueError(
            f"{descriptor_path}: scanner.json SHA-256 mismatch "
            f"(expected {expected_sha256}, got {actual_sha})"
        )
    if expected_app is not None and parsed["app"] != expected_app:
        raise ValueError(
            f"{descriptor_path}: app {parsed['app']!r} != expected {expected_app!r}"
        )
    if expected_operation is not None and parsed["operation"] != expected_operation:
        raise ValueError(
            f"{descriptor_path}: operation {parsed['operation']!r} != "
            f"expected {expected_operation!r}"
        )
    return parsed


def resolve_expected_descriptor_sha256(profile: dict[str, Any]) -> str:
    """Resolve the authoritative pinned descriptor SHA-256 from env or profile."""
    env_sha = os.environ.get(DESCRIPTOR_SHA256_ENV_VAR, "").strip()
    prof_sha = str(profile.get("descriptor_sha256") or "").strip()
    if env_sha and prof_sha and env_sha != prof_sha:
        raise ValueError(
            f"{DESCRIPTOR_SHA256_ENV_VAR}={env_sha!r} disagrees with "
            f"profile descriptor_sha256={prof_sha!r}"
        )
    digest = env_sha or prof_sha
    if not _SHA256_HEX_RE.fullmatch(digest):
        raise ValueError(
            f"A 64-char hex scanner descriptor SHA-256 must be pinned via "
            f"{DESCRIPTOR_SHA256_ENV_VAR} (or profile descriptor_sha256), got {digest!r}"
        )
    return digest


def _validate_option_value(opt_def: dict[str, Any], value: Any, where: str) -> None:
    opt_type = opt_def["type"]
    if opt_type == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"{where}: expected boolean, got {value!r}")
    elif opt_type == "integer":
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{where}: expected integer, got {value!r}")
    elif opt_type == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{where}: expected number, got {value!r}")
    elif opt_type == "string":
        if not isinstance(value, str):
            raise ValueError(f"{where}: expected string, got {value!r}")
    if "enum" in opt_def and value not in opt_def["enum"]:
        raise ValueError(f"{where}: value {value!r} not in enum {opt_def['enum']!r}")
    if "minimum" in opt_def and value < opt_def["minimum"]:
        raise ValueError(f"{where}: value {value!r} < minimum {opt_def['minimum']!r}")
    if "maximum" in opt_def and value > opt_def["maximum"]:
        raise ValueError(f"{where}: value {value!r} > maximum {opt_def['maximum']!r}")


def _validate_multi_role_output(
    out: dict[str, Any], input_cfg: dict[str, Any] | None
) -> None:
    """``input_role`` and ``input_range`` tie an output to the inputs of a multi-role CLI."""
    role = out.get("role")
    if not {"input_role", "input_range"} & set(out):
        return
    if input_cfg is None or out["delivery"] != "source-image":
        raise ValueError(
            f"Output {role!r}: input_role and input_range require input.stream "
            f"{multi_input.STREAM!r} and delivery 'source-image'"
        )
    required = input_cfg["required_roles"]
    always = [required] if isinstance(required, list) else required["values"].values()
    if "input_role" in out and (
        input_cfg["geometry"] != "same-grid"
        or any(out["input_role"] not in listed for listed in always)
    ):
        raise ValueError(
            f"Output {role!r}: input_role must be a role that a same-grid input "
            "always requires"
        )
    top = out.get("input_range", 1)
    if isinstance(top, bool) or not isinstance(top, (int, float)) or not top > 0:
        raise ValueError(f"Output {role!r}: input_range must be a positive number")


def validate_profile(
    profile: Any, descriptor: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Validate a reviewed Siemens OpenRecon webapp profile."""
    if not isinstance(profile, dict):
        raise ValueError("openrecon_profile.json must be a JSON object")
    if profile.get("schema_version") != PROFILE_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported profile schema_version: {profile.get('schema_version')!r}"
        )
    app = profile.get("app", "")
    operation = profile.get("operation", "")
    config_id = profile.get("config_id", "")
    if not _SAFE_ID_RE.fullmatch(str(app)):
        raise ValueError(f"Invalid profile app: {app!r}")
    if not _SAFE_ID_RE.fullmatch(str(operation)):
        raise ValueError(f"Invalid profile operation: {operation!r}")
    if not _OPENRECON_PARAM_ID_RE.fullmatch(str(config_id)):
        raise ValueError(f"Invalid profile config_id: {config_id!r}")
    if (
        not isinstance(profile.get("software_name"), str)
        or not profile["software_name"].strip()
    ):
        raise ValueError("Profile requires non-empty software_name")

    install_dir = profile.get("install_dir", "")
    if (
        not isinstance(install_dir, str)
        or not install_dir.startswith("/opt/")
        or ".." in Path(install_dir).parts
    ):
        raise ValueError(f"Profile install_dir must sit under /opt/: {install_dir!r}")

    if "descriptor_sha256" in profile and profile["descriptor_sha256"] is not None:
        pinned_sha = profile["descriptor_sha256"]
        if not isinstance(pinned_sha, str) or not _SHA256_HEX_RE.fullmatch(pinned_sha):
            raise ValueError(
                f"Profile descriptor_sha256 must be a 64-char hex digest, "
                f"got {pinned_sha!r}"
            )

    input_cfg = profile.get("input")
    if not isinstance(input_cfg, dict):
        raise ValueError("Profile requires an input object")
    stream = input_cfg.get("stream")
    if stream not in _SUPPORTED_STREAMS:
        raise ValueError(f"Unsupported profile input.stream: {stream!r}")
    if stream == MULTI_FRAME_STREAM:
        qmr.validate_frames_config(input_cfg)
    elif "frames" in input_cfg:
        raise ValueError(f"input.frames requires input.stream {MULTI_FRAME_STREAM!r}")
    input_role = input_cfg.get("role", "")
    if not _SAFE_FIELD_RE.fullmatch(str(input_role)):
        raise ValueError(f"Invalid profile input.role: {input_role!r}")
    is_multi = input_cfg["stream"] == multi_input.STREAM
    min_slices = input_cfg.get("min_slices", 2)
    # Relaxometry of a single slice is common; a single-volume input is a stack.
    lowest = 1 if stream == MULTI_FRAME_STREAM or is_multi else 2
    if (
        isinstance(min_slices, bool)
        or not isinstance(min_slices, int)
        or min_slices < lowest
    ):
        raise ValueError(
            f"input.min_slices must be an integer >= {lowest}, got {min_slices!r}"
        )
    if is_multi:
        multi_input.validate_input(input_cfg)

    options_cfg = profile.get("options", {})
    if not isinstance(options_cfg, dict):
        raise ValueError("Profile options must be an object")
    exposed_param_ids: set[str] = {"config", "sendoriginal"}
    exposed_param_ids.update(
        param["id"] for param in multi_input.label_parameters(input_cfg)
    )
    for opt_name, spec in options_cfg.items():
        if not isinstance(spec, dict):
            raise ValueError(f"Profile option {opt_name!r} must be an object")
        has_fixed = "fixed" in spec
        has_expose = "expose" in spec
        has_derive = "derive" in spec
        if (has_fixed and (has_expose or has_derive)) or not (
            has_fixed or has_expose or has_derive
        ):
            raise ValueError(
                f"Profile option {opt_name!r} must declare 'fixed', 'expose', "
                "'derive', or 'expose' with 'derive'"
            )
        if has_derive and stream != MULTI_FRAME_STREAM and not is_multi:
            raise ValueError(
                f"Profile option {opt_name!r}: 'derive' requires input.stream "
                f"{MULTI_FRAME_STREAM!r} or {multi_input.STREAM!r}"
            )
        if "role" in spec and not (has_derive and is_multi):
            raise ValueError(
                f"Profile option {opt_name!r}: 'role' requires 'derive' and "
                f"input.stream {multi_input.STREAM!r}"
            )
        qmr.validate_derived_option(opt_name, spec)
        if has_expose:
            exp = spec["expose"]
            if not isinstance(exp, dict):
                raise ValueError(
                    f"Profile option {opt_name!r}.expose must be an object"
                )
            pid = exp.get("id", "")
            if not isinstance(pid, str) or not _OPENRECON_PARAM_ID_RE.fullmatch(pid):
                raise ValueError(
                    f"Exposed OpenRecon parameter id must match ^[A-Za-z0-9]+$, "
                    f"got {pid!r}"
                )
            if pid in exposed_param_ids:
                raise ValueError(f"Duplicate OpenRecon parameter id: {pid!r}")
            exposed_param_ids.add(pid)
            if not isinstance(exp.get("label"), str) or not exp["label"].strip():
                raise ValueError(f"Exposed parameter {pid!r} requires non-empty label")
            if "default" not in exp:
                raise ValueError(f"Exposed parameter {pid!r} requires a default value")
            if not isinstance(exp.get("required", False), bool):
                raise ValueError(f"Exposed parameter {pid!r}: required must be boolean")
            if exp.get("required") and has_derive:
                raise ValueError(
                    f"Exposed parameter {pid!r} cannot be both required and derived"
                )
    if len(exposed_param_ids) > MAX_OPENRECON_PARAMETERS:
        raise ValueError(
            f"Profile exposes {len(exposed_param_ids)} OpenRecon parameters "
            f"(maximum is {MAX_OPENRECON_PARAMETERS})"
        )

    outputs_cfg = profile.get("outputs")
    if not isinstance(outputs_cfg, list) or not outputs_cfg:
        raise ValueError("Profile outputs must be a non-empty list")
    seen_roles: set[str] = set()
    seen_products: set[str] = set()
    for out in outputs_cfg:
        if not isinstance(out, dict):
            raise ValueError("Each profile output must be an object")
        role = out.get("role", "")
        if not _SAFE_FIELD_RE.fullmatch(str(role)):
            raise ValueError(f"Invalid output role: {role!r}")
        if role in seen_roles:
            raise ValueError(f"Duplicate output role in profile: {role!r}")
        seen_roles.add(role)
        product = out.get("product", "")
        if not isinstance(product, str) or not _PRODUCT_TOKEN_RE.fullmatch(product):
            raise ValueError(
                f"Output {role!r} product token must match ^[A-Z0-9_]{{1,16}}$, "
                f"got {product!r}"
            )
        if product in seen_products:
            raise ValueError(f"Duplicate product token in profile: {product!r}")
        seen_products.add(product)
        delivery = out.get("delivery")
        if delivery not in _SUPPORTED_DELIVERIES:
            raise ValueError(
                f"Output {role!r} has unsupported delivery {delivery!r} "
                f"(supported: {sorted(_SUPPORTED_DELIVERIES)})"
            )
        if delivery == dwi.DELIVERY and input_cfg["stream"] != dwi.STREAM:
            raise ValueError(
                f"Output {role!r} delivery {delivery!r} requires input.stream "
                f"{dwi.STREAM!r}"
            )
        if not isinstance(out.get("optional", False), bool):
            raise ValueError(f"Output {role!r} optional must be a boolean")
        suffix = out.get("series_suffix", "")
        if not isinstance(suffix, str) or not suffix.strip() or len(suffix) > 32:
            raise ValueError(f"Output {role!r} requires series_suffix (1..32 chars)")
        qmr.validate_quantitative_output(out)
        _validate_multi_role_output(out, input_cfg if is_multi else None)

    runtime_cfg = profile.get("runtime")
    if not isinstance(runtime_cfg, dict):
        raise ValueError("Profile requires a runtime object")
    timeout = runtime_cfg.get("timeout_seconds")
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, int)
        or not (1 <= timeout <= MAX_TIMEOUT_SECONDS)
    ):
        raise ValueError(
            "runtime.timeout_seconds must be an integer in "
            f"1..{MAX_TIMEOUT_SECONDS}, got {timeout!r}"
        )
    workspace_root = runtime_cfg.get("workspace_root", "")
    if (
        not isinstance(workspace_root, str)
        or not workspace_root.startswith("/tmp/")
        or ".." in Path(workspace_root).parts
    ):
        raise ValueError(
            f"runtime.workspace_root must sit under /tmp/: {workspace_root!r}"
        )

    if descriptor is not None:
        if descriptor["app"] != app or descriptor["operation"] != operation:
            raise ValueError(
                f"Profile ({app}/{operation}) does not match scanner.json "
                f"({descriptor['app']}/{descriptor['operation']})"
            )
        required_inputs = [item for item in descriptor["inputs"] if item["required"]]
        if is_multi:
            multi_input.validate_descriptor(profile, descriptor)
        elif len(required_inputs) != 1 or required_inputs[0]["role"] != input_role:
            raise ValueError(
                f"Profile input.role={input_role!r} does not match scanner.json "
                f"single required input {[item['role'] for item in required_inputs]!r}"
            )
        if (
            input_cfg["stream"] == dwi.STREAM
            and dwi.CAPABILITY not in descriptor["invocation"]["capabilities"]
        ):
            raise ValueError(
                f"Profile input.stream {dwi.STREAM!r} requires scanner.json "
                f"capability {dwi.CAPABILITY!r}"
            )
        desc_options = {opt["name"]: opt for opt in descriptor.get("options", [])}
        for opt_name, spec in options_cfg.items():
            if opt_name not in desc_options:
                raise ValueError(
                    f"Profile option {opt_name!r} is not declared in scanner.json"
                )
            opt_def = desc_options[opt_name]
            if "fixed" in spec:
                _validate_option_value(
                    opt_def, spec["fixed"], f"options.{opt_name}.fixed"
                )
            elif "derive" not in spec:
                if not spec["expose"].get("required"):
                    _validate_option_value(
                        opt_def,
                        spec["expose"]["default"],
                        f"options.{opt_name}.expose.default",
                    )
            elif spec["derive"] in qmr.PER_FRAME_QUANTITIES and (
                opt_def["type"] != "string"
            ):
                raise ValueError(
                    f"Profile option {opt_name!r} derives one value per frame, but "
                    f"scanner.json declares type {opt_def['type']!r}"
                )
        unknown_conditions = qmr.referenced_options(profile) - set(desc_options)
        if unknown_conditions:
            raise ValueError(
                f"Profile conditions use options that scanner.json does not declare: "
                f"{sorted(unknown_conditions)}"
            )
        desc_outputs = {out["role"]: out for out in descriptor["outputs"]}
        for out in outputs_cfg:
            role = out["role"]
            if role not in desc_outputs:
                raise ValueError(
                    f"Profile output role {role!r} is not declared in scanner.json"
                )
            desc_out = desc_outputs[role]
            if out["delivery"] in grid_qc.DELIVERIES:
                grid_qc.validate_output(out, desc_out)
                continue
            if (
                desc_out["gridMode"] != "source-slices"
                or desc_out["gridCheck"] != "exact-input"
            ):
                raise ValueError(
                    f"Profile output {role!r} uses same-grid delivery "
                    f"{out['delivery']!r}, but scanner.json declares "
                    f"gridMode={desc_out['gridMode']!r}, "
                    f"gridCheck={desc_out['gridCheck']!r}"
                )
            if (
                out["delivery"] == "source-image"
                and desc_out["encoding"] != "intensity-image"
            ):
                raise ValueError(
                    f"Output {role!r} delivery 'source-image' requires "
                    "intensity-image encoding"
                )
            if (
                out["delivery"] == "source-label"
                and desc_out["encoding"] != "label-map"
            ):
                raise ValueError(
                    f"Output {role!r} delivery 'source-label' requires "
                    "label-map encoding"
                )
            if out["delivery"] == "source-quantitative" and desc_out[
                "encoding"
            ] not in ("quantitative-map", "intensity-image"):
                raise ValueError(
                    f"Output {role!r} delivery 'source-quantitative' requires "
                    "quantitative-map or intensity-image encoding"
                )
            if (out["delivery"] == dwi.DELIVERY) != (
                desc_out["encoding"] == dwi.ENCODING
            ):
                raise ValueError(
                    f"Output {role!r}: delivery {dwi.DELIVERY!r} and encoding "
                    f"{dwi.ENCODING!r} require each other"
                )
            if out.get("optional", False) and desc_out.get("required", True):
                raise ValueError(
                    f"Profile output {role!r} is optional, but scanner.json requires it"
                )
    return profile


def _uses_output_file_placeholder(descriptor: dict[str, Any]) -> bool:
    inv = descriptor.get("invocation") or {}
    tokens = list(inv.get("args") or [])
    for extra in (inv.get("optionalArgs") or {}).values():
        tokens.extend(extra)
    for spec in (inv.get("optionArgs") or {}).values():
        if isinstance(spec, list):
            tokens.extend(spec)
        elif isinstance(spec, dict):
            tokens.extend(spec.get("true") or [])
            tokens.extend(spec.get("false") or [])
    return any("{output_file}" in token for token in tokens)


def expand_scanner_command(
    descriptor: dict[str, Any],
    *,
    inputs: dict[str, str],
    output_dir: str,
    report_path: str,
    options: dict[str, Any] | None = None,
    output_file: str | None = None,
    threads: int = 1,
) -> list[str]:
    """Expand scanner.json invocation templates into a literal argv list."""
    validate_scanner_descriptor(descriptor)
    options = options or {}
    resolved_options: dict[str, Any] = {}
    for opt in descriptor.get("options", []):
        name = opt["name"]
        if name in options:
            val = options[name]
        elif "default" in opt:
            val = opt["default"]
            if val == "" and opt["type"] != "string":
                continue  # Several descriptors write "no default" this way.
        else:
            continue
        _validate_option_value(opt, val, f"{descriptor['app']}.options.{name}")
        resolved_options[name] = val

    for inp in descriptor["inputs"]:
        if inp["required"] and inp["role"] not in inputs:
            raise ValueError(
                f"{descriptor['app']}: missing required input role {inp['role']!r}"
            )

    def _substitute(token: str) -> str:
        def _replace(match: re.Match[str]) -> str:
            key = match.group(1)
            if key == "output_dir":
                return output_dir
            if key == "output_file":
                if not output_file:
                    raise ValueError(f"{descriptor['app']}: output_file is required")
                return output_file
            if key == "report":
                return report_path
            if key == "threads":
                return str(threads)
            if key.startswith("input:"):
                role = key.removeprefix("input:")
                if role not in inputs:
                    raise ValueError(
                        f"{descriptor['app']}: missing input path for {role!r}"
                    )
                return inputs[role]
            if key.startswith("opt:"):
                name = key.removeprefix("opt:")
                if name not in resolved_options:
                    raise ValueError(
                        f"{descriptor['app']}: missing value for option {name!r}"
                    )
                return str(resolved_options[name])
            raise ValueError(f"{descriptor['app']}: unsupported placeholder {{{key}}}")

        return _PLACEHOLDER_RE.sub(_replace, token)

    inv = descriptor["invocation"]
    argv = [_substitute(token) for token in inv["args"]]
    for role, tokens in (inv.get("optionalArgs") or {}).items():
        if role in inputs and inputs[role]:
            argv.extend(_substitute(token) for token in tokens)
    for name, spec in (inv.get("optionArgs") or {}).items():
        if name not in resolved_options:
            continue
        val = resolved_options[name]
        if isinstance(spec, list):
            if val == "":
                continue
            argv.extend(_substitute(token) for token in spec)
        else:
            branch = spec.get("true") if val else spec.get("false")
            for token in branch or []:
                argv.append(_substitute(token))
    return argv


def resolve_report_artifacts(
    report_path: Path,
    output_dir: Path,
    *,
    expected_app: str,
    expected_operation: str,
    requested_roles: list[str],
    expected_output_dir_real: Path | None = None,
    expected_output_dir_stat: tuple[int, int] | None = None,
    expected_run_dir_real: Path | None = None,
    require_nifti_extensions: bool = True,
    optional_roles: frozenset[str] = frozenset(),
    table_roles: frozenset[str] = frozenset(),
    qc_report_roles: frozenset[str] = frozenset(),
) -> tuple[dict[str, Path], dict[str, Any]]:
    """Parse structured --report JSON and enforce strict transaction containment.

    ``optional_roles`` may be absent from the report. ``table_roles`` are resolved
    when present and hold text files, such as corrected gradient tables.
    """
    if not report_path.exists():
        raise WebappCliError(f"CLI did not write required report JSON at {report_path}")
    if report_path.is_symlink():
        raise WebappCliError(
            f"CLI report path must be a regular file, not a symlink: {report_path}"
        )
    report_st = report_path.lstat()
    if not stat.S_ISREG(report_st.st_mode):
        raise WebappCliError(f"CLI report path is not a regular file: {report_path}")
    if expected_run_dir_real is not None:
        if not report_path.resolve().is_relative_to(expected_run_dir_real):
            raise WebappCliError(
                f"CLI report path escapes transaction directory: {report_path}"
            )

    if output_dir.is_symlink():
        raise WebappCliError(
            f"Output directory was replaced by a symlink: {output_dir}"
        )
    out_st = output_dir.lstat()
    if not stat.S_ISDIR(out_st.st_mode):
        raise WebappCliError(f"Output directory is no longer a directory: {output_dir}")
    root_resolved = output_dir.resolve()
    if (
        expected_output_dir_real is not None
        and root_resolved != expected_output_dir_real
    ):
        raise WebappCliError(
            f"Output directory identity changed: {root_resolved} != "
            f"{expected_output_dir_real}"
        )
    if (
        expected_output_dir_stat is not None
        and (
            out_st.st_dev,
            out_st.st_ino,
        )
        != expected_output_dir_stat
    ):
        raise WebappCliError("Output directory inode changed during CLI execution")

    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise WebappCliError(f"Could not parse CLI report JSON: {exc}") from exc
    if not isinstance(report, dict):
        raise WebappCliError("CLI report JSON must be an object")
    if report.get("schemaVersion") != 1:
        raise WebappCliError(
            f"CLI report has unsupported schemaVersion: {report.get('schemaVersion')!r}"
        )
    if (
        report.get("app") != expected_app
        or report.get("operation") != expected_operation
    ):
        raise WebappCliError(
            f"CLI report identity mismatch: got ({report.get('app')!r}, "
            f"{report.get('operation')!r}), expected ({expected_app!r}, "
            f"{expected_operation!r})"
        )
    # Several released CLIs name the same v1 list "outputs".
    artifacts = report.get("artifacts", report.get("outputs"))
    if not isinstance(artifacts, list):
        raise WebappCliError("CLI report JSON is missing an artifacts list")

    by_role: dict[str, list[Path]] = {}
    for entry in artifacts:
        if not isinstance(entry, dict):
            continue
        role = entry.get("role")
        raw_path = entry.get("path")
        if not isinstance(role, str) or not isinstance(raw_path, str) or not raw_path:
            continue
        candidate = Path(raw_path)
        if not candidate.is_absolute():
            candidate = output_dir / candidate
        resolved = candidate.resolve()
        if not resolved.is_relative_to(root_resolved):
            raise WebappCliError(
                f"CLI report artifact for role {role!r} escapes output directory: "
                f"{raw_path!r}"
            )
        if not resolved.is_file() or not stat.S_ISREG(resolved.lstat().st_mode):
            raise WebappCliError(
                f"CLI report artifact for role {role!r} is not a regular file: "
                f"{resolved}"
            )
        by_role.setdefault(role, []).append(resolved)

    resolved_map: dict[str, Path] = {}
    for role in [*requested_roles, *sorted(table_roles)]:
        matches = by_role.get(role, [])
        if not matches and (role in optional_roles or role in table_roles):
            continue
        if len(matches) != 1:
            raise WebappCliError(
                f"CLI report expected exactly 1 artifact for role {role!r}, "
                f"found {len(matches)}"
            )
        artifact_path = matches[0]
        if role in table_roles:
            resolved_map[role] = artifact_path
            continue
        if role in qc_report_roles:
            if artifact_path.suffix.lower() != ".json":
                raise WebappCliError(
                    f"CLI report artifact for role {role!r} must be a JSON file, "
                    f"got {artifact_path.name!r}"
                )
        elif require_nifti_extensions and not artifact_path.name.lower().endswith(
            _NIFTI_EXTENSIONS
        ):
            raise WebappCliError(
                f"CLI report artifact for role {role!r} must be a NIfTI file "
                f"(.nii or .nii.gz), got {artifact_path.name!r}"
            )
        resolved_map[role] = artifact_path
    metrics = report.get("metrics") if isinstance(report.get("metrics"), dict) else {}
    return resolved_map, metrics


def _meta_from_image(image: Any, mrd_mod: Any) -> Any:
    attribute_string = getattr(image, "attribute_string", "")
    if not attribute_string:
        return mrd_mod.Meta()
    try:
        return mrd_mod.Meta.deserialize(attribute_string)
    except Exception:
        logging.warning(
            "Could not deserialize source MRD metadata; using a new Meta block"
        )
        return mrd_mod.Meta()


def _meta_text(meta: Any, key: str) -> str:
    value = meta.get(key)
    if isinstance(value, (list, tuple)):
        value = value[0] if value else ""
    return str(value or "").strip()


def _normalized(vector: Any) -> np.ndarray | None:
    arr = np.asarray(vector, dtype=float)
    if arr.shape != (3,) or not np.all(np.isfinite(arr)):
        return None
    norm = float(np.linalg.norm(arr))
    if norm < 1e-8:
        return None
    return arr / norm


def _meta_vector(meta: Any, key: str) -> np.ndarray | None:
    value = meta.get(key)
    if value is None:
        return None
    if isinstance(value, str):
        value = value.replace("\\", " ").replace(",", " ").split()
    try:
        arr = np.asarray([float(item) for item in value], dtype=float)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Malformed {key} MRD metadata vector: {value!r}") from exc
    if arr.shape != (3,) or not np.all(np.isfinite(arr)):
        raise ValueError(
            f"Non-finite or invalid-shape {key} MRD metadata vector: {value!r}"
        )
    norm = float(np.linalg.norm(arr))
    if norm < 1e-8:
        raise ValueError(f"Zero-length {key} MRD metadata vector")
    return arr / norm


def _header_vector(
    raw: Any, name: str, *, allow_zero: bool = False
) -> np.ndarray | None:
    arr = np.asarray(raw, dtype=float)
    if arr.shape != (3,) or not np.all(np.isfinite(arr)):
        raise ValueError(
            f"MRD header.{name} contains non-finite or invalid values: {raw!r}"
        )
    if allow_zero and np.all(arr == 0.0):
        return None
    norm = float(np.linalg.norm(arr))
    if norm < 1e-8:
        raise ValueError(f"MRD header.{name} is zero-length or degenerate: {raw!r}")
    return arr / norm


def _image_directions(
    image: Any, mrd_mod: Any
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Resolve orthonormal (read, phase, slice) directions without flipping handedness.

    Preference order for ``slice_dir``:
    1. Explicit ``ImageSliceNormDir`` metadata vector.
    2. Explicit ``header.slice_dir`` (verified orthogonal to in-plane vectors).
    3. Right-handed ``read_dir x phase_dir`` only when ``ImageSliceNormDir`` is
       absent and ``header.slice_dir`` is all zeros.

    Malformed or non-finite direction vectors always raise instead of falling
    back to a cross product.
    """
    header = image.getHead()
    meta = _meta_from_image(image, mrd_mod)
    meta_read = _meta_vector(meta, "ImageRowDir")
    meta_phase = _meta_vector(meta, "ImageColumnDir")
    read_dir = (
        meta_read
        if meta_read is not None
        else _header_vector(header.read_dir, "read_dir")
    )
    phase_dir = (
        meta_phase
        if meta_phase is not None
        else _header_vector(header.phase_dir, "phase_dir")
    )
    assert read_dir is not None and phase_dir is not None
    if abs(float(np.dot(read_dir, phase_dir))) > 1e-3:
        raise ValueError(
            "MRD in-plane read_dir and phase_dir vectors are not orthogonal"
        )

    meta_slice = _meta_vector(meta, "ImageSliceNormDir")
    header_slice = _header_vector(header.slice_dir, "slice_dir", allow_zero=True)
    if meta_slice is not None:
        slice_dir = meta_slice
    elif header_slice is not None:
        if (
            abs(float(np.dot(header_slice, read_dir))) > 1e-3
            or abs(float(np.dot(header_slice, phase_dir))) > 1e-3
        ):
            raise ValueError(
                "MRD header.slice_dir is irreconcilable with in-plane direction vectors"
            )
        slice_dir = header_slice
    else:
        slice_dir = _normalized(np.cross(read_dir, phase_dir))
    if slice_dir is None:
        raise ValueError("MRD image is missing a valid slice direction vector")

    basis = np.column_stack((read_dir, phase_dir, slice_dir))
    if not np.allclose(basis.T @ basis, np.eye(3), atol=1e-3):
        raise ValueError("MRD direction vectors do not form an orthonormal basis")
    return read_dir, phase_dir, slice_dir


def mrd_lps_to_nifti_ras_affine(
    position: Any,
    read_dir: Any,
    phase_dir: Any,
    slice_dir: Any,
    voxel_size: Any,
    shape_xyz: Any,
    *,
    centered_z: bool = False,
) -> np.ndarray:
    """Convert centered MRD LPS geometry to a NIfTI RAS affine.

    For 2D slice messages, ``ImageHeader.position`` is the center of slice 0 in
    in-plane (read, phase) coordinates, so ``centered_z=False``.
    For an explicit 3D MRD volume message, ``ImageHeader.position`` is the 3D
    center of the volume across all three axes, so ``centered_z=True``.
    """
    dirs = [np.asarray(item, dtype=float) for item in (read_dir, phase_dir, slice_dir)]
    basis = np.column_stack(dirs)
    if not np.allclose(basis.T @ basis, np.eye(3), atol=1e-3):
        raise ValueError("MRD direction vectors must form an orthonormal basis")
    spacing = np.asarray(voxel_size, dtype=float)
    if np.any(spacing <= 0) or not np.all(np.isfinite(spacing)):
        raise ValueError(
            f"MRD voxel sizes must be positive and finite, got {spacing.tolist()}"
        )
    shape = np.asarray(shape_xyz, dtype=float)
    origin_lps = (
        np.asarray(position, dtype=float)
        - dirs[0] * spacing[0] * (shape[0] - 1.0) / 2.0
        - dirs[1] * spacing[1] * (shape[1] - 1.0) / 2.0
    )
    if centered_z:
        origin_lps = origin_lps - dirs[2] * spacing[2] * (shape[2] - 1.0) / 2.0
    lps_to_ras = np.diag([-1.0, -1.0, 1.0])
    affine = np.eye(4, dtype=float)
    affine[:3, :3] = np.column_stack(
        [lps_to_ras @ direction * step for direction, step in zip(dirs, spacing)]
    )
    affine[:3, 3] = lps_to_ras @ origin_lps
    return affine


def _slice_spacing(headers: list[Any], slice_axis: np.ndarray) -> float:
    if len(headers) == 1:
        thickness = float(headers[0].field_of_view[2])
        if not (np.isfinite(thickness) and thickness > 0.0):
            raise ValueError(f"MRD slice has an invalid thickness: {thickness}")
        return thickness
    locations = sorted(
        float(np.dot(np.asarray(header.position, dtype=float), slice_axis))
        for header in headers
    )
    diffs = np.diff(locations)
    if np.any(diffs <= 1e-4):
        raise ValueError("MRD series contains duplicate or unresolved slice positions")
    spacing = (locations[-1] - locations[0]) / (len(locations) - 1)
    if not np.allclose(diffs, spacing, rtol=0.05, atol=0.05):
        raise ValueError(f"MRD series has irregular slice spacing: {diffs.tolist()}")
    return float(spacing)


def _source_series_uid(image: Any, mrd_mod: Any) -> str:
    meta = _meta_from_image(image, mrd_mod)
    return openrecon_metadata._source_uid(meta, "SeriesInstanceUID")


def _calibration_signature(
    image: Any, mrd_mod: Any
) -> tuple[float | None, float | None, str]:
    meta = _meta_from_image(image, mrd_mod)

    def _opt_float(key: str) -> float | None:
        raw = _meta_text(meta, key)
        if not raw:
            return None
        try:
            val = float(raw)
        except ValueError as exc:
            raise ValueError(f"Invalid numeric {key} metadata value: {raw!r}") from exc
        if not np.isfinite(val):
            raise ValueError(f"Non-finite {key} metadata value: {raw!r}")
        return val

    return (
        _opt_float("RescaleSlope"),
        _opt_float("RescaleIntercept"),
        _meta_text(meta, "RescaleType"),
    )


def mrd_group_key(
    image: Any, mrd_mod: Any = None
) -> tuple[int, str, int, int, int, int, int, int]:
    """Identify one coherent source volume across measurement, series, and counters."""
    mrd_mod = mrd_mod or ismrmrd
    header = image.getHead()
    series_uid = _source_series_uid(image, mrd_mod) if mrd_mod is not None else ""
    return (
        int(getattr(header, "measurement_uid", 0)),
        series_uid,
        int(getattr(header, "image_series_index", 0)),
        int(getattr(header, "contrast", 0)),
        int(getattr(header, "phase", 0)),
        int(getattr(header, "repetition", 0)),
        int(getattr(header, "set", 0)),
        int(getattr(header, "average", 0)),
    )


def _validate_uniform_group_metadata(images: list[Any], mrd_mod: Any) -> None:
    dtypes = {np.asarray(img.data).dtype for img in images}
    if len(dtypes) > 1:
        raise ValueError(
            f"MRD series mixes incompatible pixel dtypes across slices: "
            f"{sorted(str(dt) for dt in dtypes)}"
        )
    first_cal = _calibration_signature(images[0], mrd_mod)
    for index, img in enumerate(images[1:], start=1):
        cal = _calibration_signature(img, mrd_mod)
        same_type = cal[2] == first_cal[2]
        same_slope = (cal[0] is None and first_cal[0] is None) or (
            cal[0] is not None
            and first_cal[0] is not None
            and np.isclose(cal[0], first_cal[0], rtol=1e-5, atol=1e-8)
        )
        same_intercept = (cal[1] is None and first_cal[1] is None) or (
            cal[1] is not None
            and first_cal[1] is not None
            and np.isclose(cal[1], first_cal[1], rtol=1e-5, atol=1e-8)
        )
        if not (same_type and same_slope and same_intercept):
            raise ValueError(
                f"Inconsistent intensity calibration on slice {index}: "
                f"{cal} != {first_cal}"
            )


def mrd_images_to_volume(
    images: list[Any],
    *,
    min_slices: int = 2,
    allow_explicit_3d: bool = True,
    mrd_mod: Any = None,
) -> PreparedVolume:
    """Reconstruct one ordered 3D NIfTI volume (X=read, Y=phase, Z=slice)."""
    mrd_mod = mrd_mod or ismrmrd
    if not images:
        raise ValueError("No MRD images supplied")
    group_keys = {mrd_group_key(img, mrd_mod) for img in images}
    if len(group_keys) > 1:
        raise ValueError(
            f"MRD images belong to {len(group_keys)} conflicting source groups: "
            f"{sorted(group_keys)}"
        )
    group_key = next(iter(group_keys))
    _validate_uniform_group_metadata(images, mrd_mod)

    first_head = images[0].getHead()
    if len(images) == 1 and int(first_head.matrix_size[2]) > 1:
        if not allow_explicit_3d:
            raise ValueError("Explicit 3D MRD volume messages are disabled by profile")
        raw = np.asarray(images[0].data)
        if np.iscomplexobj(raw):
            raw = np.abs(raw)
        if raw.ndim == 4:
            if raw.shape[0] != 1:
                raise ValueError(
                    f"Expected single-channel 3D MRD volume, got {raw.shape[0]} channels"
                )
            vol_zyx = raw[0]
        elif raw.ndim == 3:
            vol_zyx = raw
        else:
            raise ValueError(f"Unexpected 3D MRD array shape: {raw.shape}")
        nz, ny, nx = vol_zyx.shape
        if nz < min_slices:
            raise ValueError(
                f"3D MRD volume has {nz} slices; at least {min_slices} required"
            )
        matrix = tuple(int(v) for v in first_head.matrix_size[:3])
        if matrix != (nx, ny, nz):
            raise ValueError(
                f"3D MRD matrix_size {matrix} does not match pixel array {(nx, ny, nz)}"
            )
        fov = np.asarray(first_head.field_of_view[:3], dtype=float)
        voxel_size = (fov[0] / nx, fov[1] / ny, fov[2] / nz)
        read_dir, phase_dir, slice_dir = _image_directions(images[0], mrd_mod)
        affine = mrd_lps_to_nifti_ras_affine(
            first_head.position,
            read_dir,
            phase_dir,
            slice_dir,
            voxel_size,
            (nx, ny, nz),
            centered_z=True,
        )
        input_dtype = (
            np.float64
            if vol_zyx.dtype
            in (np.dtype(np.int32), np.dtype(np.uint32), np.dtype(np.float64))
            else np.float32
        )
        volume_xyz = np.ascontiguousarray(
            vol_zyx.transpose((2, 1, 0)).astype(input_dtype)
        )
        return PreparedVolume(
            group_key=group_key,
            sources=[images[0]],
            volume_xyz=volume_xyz,
            affine=affine,
            is_explicit_3d=True,
        )

    if len(images) < min_slices:
        raise ValueError(
            f"Expected at least {min_slices} 2D MRD slices, received {len(images)}"
        )
    read_dir, phase_dir, slice_axis = _image_directions(images[0], mrd_mod)
    ordered = sorted(
        images,
        key=lambda img: (
            float(np.dot(np.asarray(img.getHead().position, dtype=float), slice_axis)),
            int(img.getHead().image_index),
        ),
    )
    planes: list[np.ndarray] = []
    for img in ordered:
        arr = np.asarray(img.data)
        if np.iscomplexobj(arr):
            arr = np.abs(arr)
        if arr.ndim == 4:
            if arr.shape[0] != 1 or arr.shape[1] != 1:
                raise ValueError(
                    f"Expected single-channel 2D MRD slice, got shape {arr.shape}"
                )
            plane = arr[0, 0]
        elif arr.ndim == 3:
            if arr.shape[0] != 1:
                raise ValueError(
                    f"Expected single-slice 2D MRD message, got shape {arr.shape}"
                )
            plane = arr[0]
        elif arr.ndim == 2:
            plane = arr
        else:
            raise ValueError(f"Unexpected 2D MRD slice shape: {arr.shape}")
        planes.append(plane)

    if any(plane.shape != planes[0].shape for plane in planes):
        raise ValueError(
            f"Inconsistent MRD slice shapes: {sorted({p.shape for p in planes})}"
        )
    rows, cols = planes[0].shape
    head0 = ordered[0].getHead()
    matrix = np.asarray(head0.matrix_size, dtype=float)
    fov = np.asarray(head0.field_of_view, dtype=float)
    if (int(matrix[0]), int(matrix[1])) != (cols, rows):
        raise ValueError(
            f"MRD in-plane matrix {tuple(int(v) for v in matrix[:2])} "
            f"does not match pixel data {(cols, rows)}"
        )
    voxel_size = (
        float(fov[0] / matrix[0]),
        float(fov[1] / matrix[1]),
        _slice_spacing([img.getHead() for img in ordered], slice_axis),
    )
    affine = mrd_lps_to_nifti_ras_affine(
        head0.position,
        read_dir,
        phase_dir,
        slice_axis,
        voxel_size,
        (cols, rows, len(ordered)),
        centered_z=False,
    )
    tolerance = 0.1 * max(voxel_size)
    lps = np.diag([-1.0, -1.0, 1.0])
    for index, img in enumerate(ordered):
        shead = img.getHead()
        expected_center = (
            lps
            @ (
                affine
                @ np.array([(cols - 1.0) / 2.0, (rows - 1.0) / 2.0, float(index), 1.0])
            )[:3]
        )
        offset = float(
            np.linalg.norm(np.asarray(shead.position, dtype=float) - expected_center)
        )
        if (
            not np.allclose(shead.matrix_size[:2], matrix[:2])
            or not np.allclose(shead.field_of_view[:2], fov[:2])
            or not all(
                np.allclose(a, b, atol=1e-3)
                for a, b in zip(
                    _image_directions(img, mrd_mod), (read_dir, phase_dir, slice_axis)
                )
            )
            or offset > tolerance
        ):
            raise ValueError(
                f"Slice {index} does not lie on the regular series grid "
                f"(center offset {offset:.2f} mm > {tolerance:.2f} mm)"
            )
    input_dtype = (
        np.float64
        if planes[0].dtype
        in (np.dtype(np.int32), np.dtype(np.uint32), np.dtype(np.float64))
        else np.float32
    )
    volume_xyz = np.ascontiguousarray(
        np.stack(planes, axis=2).transpose((1, 0, 2)).astype(input_dtype)
    )
    return PreparedVolume(
        group_key=group_key,
        sources=ordered,
        volume_xyz=volume_xyz,
        affine=affine,
        is_explicit_3d=False,
    )


def _series_description(image: Any, mrd_mod: Any, fallback: str) -> str:
    meta = _meta_from_image(image, mrd_mod)
    return (
        _meta_text(meta, "SeriesDescription")
        or _meta_text(meta, "SequenceDescription")
        or fallback
    )


def _derived_description(
    source: Any, suffix: str, mrd_mod: Any, software_tag: str
) -> str:
    """Keep SeriesDescription <= 64 chars even after scanner appends _<software_tag>."""
    base = _series_description(source, mrd_mod, software_tag)
    scanner_reserve = len(f"_{software_tag}")
    max_desc = max(1, 64 - scanner_reserve)
    if len(suffix) >= max_desc:
        return suffix[:max_desc]
    return f"{base[: max_desc - len(suffix)]}{suffix}"


def _cast_for_delivery(
    data: np.ndarray,
    delivery: str,
    source_dtype: np.dtype,
) -> tuple[np.ndarray, int | None]:
    f64 = np.asarray(data, dtype=np.float64)
    if not np.all(np.isfinite(f64)):
        raise ValueError("Webapp output contains NaN or infinite voxels")
    if delivery == "source-label":
        rounded = np.rint(f64)
        max_dev = float(np.max(np.abs(f64 - rounded))) if f64.size else 0.0
        if max_dev > LABEL_INTEGRAL_TOLERANCE:
            raise ValueError(
                f"Label output contains non-integral values (max deviation {max_dev:.4g} "
                f"> {LABEL_INTEGRAL_TOLERANCE}); refusing to silently round"
            )
        if float(np.min(rounded)) < 0.0 or float(np.max(rounded)) > 32767.0:
            raise ValueError(
                f"Label output values [{np.min(rounded)}, {np.max(rounded)}] "
                "fall outside signed 16-bit non-negative range [0, 32767]"
            )
        cast = rounded.astype(np.int16)
        display_max = max(1, int(cast.max()))
        return cast, display_max

    # source-image: perform integer clamping in float64 (exact for all int32/uint32 bounds)
    if np.issubdtype(source_dtype, np.complexfloating):
        limit = float(np.finfo(np.float32).max)
        if f64.size and float(np.max(np.abs(f64))) > limit:
            raise ValueError("Webapp output overflows target float32 representation")
        return f64.astype(np.float32), None
    if source_dtype in _SUPPORTED_SOURCE_INT_DTYPES:
        info = np.iinfo(source_dtype)
        clipped = np.clip(np.rint(f64), float(info.min), float(info.max))
        return clipped.astype(source_dtype), None
    if source_dtype in _SUPPORTED_SOURCE_FLOAT_DTYPES:
        if source_dtype == np.dtype(np.float32):
            limit = float(np.finfo(np.float32).max)
            if f64.size and float(np.max(np.abs(f64))) > limit:
                raise ValueError(
                    "Webapp output overflows target float32 representation"
                )
        return f64.astype(source_dtype), None
    raise ValueError(f"Unsupported source MRD pixel dtype for delivery: {source_dtype}")


def _stamp_mrd_image(
    output: Any,
    source: Any,
    *,
    series_index: int,
    image_index: int,
    series_uid: str,
    description: str,
    software_tag: str,
    product: str | None,
    comment: str,
    display_max: int | None,
    processing: dict[str, str] | None,
    mrd_mod: Any,
    quantized: Any = None,
) -> None:
    header = copy.copy(source.getHead())
    header.data_type = output.data_type
    header.matrix_size[:] = output.getHead().matrix_size[:]
    header.channels = output.getHead().channels
    if product is not None or not header.image_type:
        header.image_type = mrd_mod.IMTYPE_MAGNITUDE
    header.image_series_index = series_index
    header.image_index = image_index + 1
    output.setHead(header)

    source_meta = _meta_from_image(source, mrd_mod)
    meta = mrd_mod.Meta.deserialize(source_meta.serialize())
    for key in list(meta.keys()):
        if key in {
            "SOPInstanceUID",
            "MultiFrameSOPInstanceUID",
            "PSMultiFrameSOPInstanceUID",
            "PSSeriesInstanceUID",
        } or key.startswith("ReferencedImageSequence"):
            del meta[key]

    meta["DataRole"] = "Image"
    meta["ImageProcessingHistory"] = ["PYTHON", "OPENRECON_WEBAPP", software_tag]
    meta["Keep_image_geometry"] = 1
    meta["SeriesInstanceUID"] = series_uid
    meta["SeriesDescription"] = description
    meta["SequenceDescriptionAdditional"] = software_tag
    if comment:
        meta["ImageComment"] = comment
        meta["ImageComments"] = comment

    if display_max is not None:
        for key in ("RescaleSlope", "RescaleIntercept", "RescaleType"):
            if key in meta.keys():
                del meta[key]
        meta["WindowCenter"] = str((display_max + 1) / 2.0)
        meta["WindowWidth"] = str(display_max + 1)

    if product is not None:
        for key in ("SequenceDescription", "ProtocolName"):
            meta[key] = description
        meta["SeriesNumberRangeNameUID"] = f"{product}_{series_uid}"
        openrecon_metadata.stamp_derived(
            meta,
            source_meta,
            product,
            series_uid,
            processing
            or openrecon_metadata.processing_metadata(software_tag, __file__, {}),
        )
    if quantized is not None:
        qmr.stamp_quantitative_meta(meta, quantized)
    output.attribute_string = meta.serialize()


def build_original_series(
    prepared: PreparedVolume,
    series_index: int,
    *,
    software_tag: str,
    mrd_mod: Any = None,
) -> list[Any]:
    """Create a restamped copy of the source series for safe delivery before CLI execution."""
    mrd_mod = mrd_mod or ismrmrd
    series_uid = openrecon_metadata.new_uid()
    description = _derived_description(
        prepared.sources[0], "_original", mrd_mod, software_tag
    )
    outputs = []
    for index, source in enumerate(prepared.sources):
        image = mrd_mod.Image.from_array(
            np.array(source.data, copy=True), transpose=False
        )
        _stamp_mrd_image(
            image,
            source,
            series_index=series_index,
            image_index=index,
            series_uid=series_uid,
            description=description,
            software_tag=software_tag,
            product=None,
            comment="",
            display_max=None,
            processing=None,
            mrd_mod=mrd_mod,
        )
        outputs.append(image)
    return outputs


def build_derived_series(
    volume_xyz: np.ndarray,
    prepared: PreparedVolume,
    *,
    series_index: int,
    suffix: str,
    product: str,
    delivery: str,
    software_tag: str,
    comment: str,
    processing: dict[str, str],
    require_nonzero_voxels: bool = False,
    allow_empty_mask: bool = False,
    display_max_override: int | None = None,
    unit: str = "",
    valid_range: tuple[float, float] | None = None,
    window: tuple[float, float] | None = None,
    mrd_mod: Any = None,
) -> list[Any]:
    """Pack a verified same-grid output NIfTI volume into MRD image messages."""
    mrd_mod = mrd_mod or ismrmrd
    if volume_xyz.shape != prepared.volume_xyz.shape:
        raise ValueError(
            f"Output grid {volume_xyz.shape} does not match source grid "
            f"{prepared.volume_xyz.shape}"
        )
    source_dtype = np.asarray(prepared.sources[0].data).dtype
    quantized = None
    zero_code = 0
    if delivery == "source-quantitative":
        quantized = qmr.quantize_quantitative_map(
            volume_xyz, unit=unit, valid_range=valid_range, window=window
        )
        cast_xyz, auto_display_max = quantized.codes, None
        zero_code = quantized.zero_code
        scaling = qmr.quantitative_comment(quantized)
        logging.info("Quantitative output %s: %s", product, scaling)
        comment = f"{comment}; {scaling}" if comment else scaling
    else:
        cast_xyz, auto_display_max = _cast_for_delivery(
            volume_xyz, delivery, source_dtype
        )
    if (
        require_nonzero_voxels
        and not allow_empty_mask
        and not np.any(cast_xyz != zero_code)
    ):
        raise ValueError(
            f"Output {product} became all zeros after conversion to {cast_xyz.dtype} "
            "and empty outputs are disallowed"
        )
    display_max = (
        display_max_override if display_max_override is not None else auto_display_max
    )
    series_uid = openrecon_metadata.new_uid()
    description = _derived_description(
        prepared.sources[0], suffix, mrd_mod, software_tag
    )

    if prepared.is_explicit_3d:
        vol_zyx = np.ascontiguousarray(cast_xyz.transpose((2, 1, 0)))
        image = mrd_mod.Image.from_array(vol_zyx[np.newaxis], transpose=False)
        _stamp_mrd_image(
            image,
            prepared.sources[0],
            series_index=series_index,
            image_index=0,
            series_uid=series_uid,
            description=description,
            software_tag=software_tag,
            product=product,
            comment=comment,
            display_max=display_max,
            processing=processing,
            mrd_mod=mrd_mod,
            quantized=quantized,
        )
        return [image]

    outputs = []
    for index, source in enumerate(prepared.sources):
        plane = np.ascontiguousarray(cast_xyz[:, :, index].T)
        image = mrd_mod.Image.from_array(plane[np.newaxis, np.newaxis], transpose=False)
        _stamp_mrd_image(
            image,
            source,
            series_index=series_index,
            image_index=index,
            series_uid=series_uid,
            description=description,
            software_tag=software_tag,
            product=product,
            comment=comment,
            display_max=display_max,
            processing=processing,
            mrd_mod=mrd_mod,
            quantized=quantized,
        )
        outputs.append(image)
    return outputs


def _config_raw_value(config: Any, key: str, default: Any, value_type: str) -> Any:
    if isinstance(config, dict):
        params = config.get("parameters", config)
        if isinstance(params, dict) and key in params:
            return params[key]
    if mrdhelper is not None:
        try:
            return mrdhelper.get_json_config_param(
                config, key, default=default, type=value_type
            )
        except Exception:
            pass
    return default


def _parse_bool(raw: Any, default: bool) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    if isinstance(raw, str):
        token = raw.strip().lower()
        if token in {"1", "true", "yes", "on"}:
            return True
        if token in {"0", "false", "no", "off"}:
            return False
    return default


def _check_offered(exp: dict[str, Any], value: Any) -> None:
    """Refuse a value that the scanner does not offer, even if the CLI knows it."""
    offered = [choice["id"] for choice in exp.get("values") or []]
    if offered and value not in [type(value)(choice) for choice in offered]:
        raise ValueError(
            f"Parameter {exp['id']!r} must be one of {offered}, got {value!r}"
        )


def resolve_runtime_options(
    profile: dict[str, Any], descriptor: dict[str, Any], config: Any
) -> tuple[bool, dict[str, Any]]:
    """Resolve sendoriginal and validated CLI options from profile + MRD config.

    An option with ``derive`` is only included when the operator changed it from
    its default; ``qmr.derive_options`` adds the others. An option exposed as
    ``required`` is also left out at its default, which then means "not entered";
    ``_check_required_options`` reports it once the original images are returned.
    """
    send_original_default = bool(profile["runtime"].get("send_original_default", True))
    send_original = _parse_bool(
        _config_raw_value(config, "sendoriginal", send_original_default, "str"),
        send_original_default,
    )
    desc_options = {opt["name"]: opt for opt in descriptor.get("options", [])}
    resolved: dict[str, Any] = {}
    for opt_name, spec in (profile.get("options") or {}).items():
        opt_def = desc_options[opt_name]
        if "fixed" in spec:
            value = spec["fixed"]
        elif "expose" not in spec:
            continue
        else:
            exp = spec["expose"]
            pid = exp["id"]
            default = exp["default"]
            raw = _config_raw_value(config, pid, default, "str")
            opt_type = opt_def["type"]
            if opt_type == "boolean":
                value = _parse_bool(raw, bool(default))
            elif opt_type == "integer":
                value = int(raw)
            elif opt_type == "number":
                value = float(raw)
            else:
                value = str(raw).strip()
            if ("derive" in spec or exp.get("required")) and value in (default, ""):
                continue
            _check_offered(exp, value)
        _validate_option_value(opt_def, value, f"runtime.options.{opt_name}")
        resolved[opt_name] = value
    return send_original, resolved


def _kill_process_group(
    proc: subprocess.Popen[str], *, grace_seconds: float = 2.0
) -> None:
    """Terminate the entire process group, ensuring descendants cannot outlive timeout."""
    try:
        if os.name == "posix":
            pgid = proc.pid
            try:
                os.killpg(pgid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            deadline = time.monotonic() + grace_seconds
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    try:
                        os.killpg(pgid, 0)
                    except ProcessLookupError:
                        break
                time.sleep(0.05)
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        else:
            proc.terminate()
            try:
                proc.wait(timeout=grace_seconds)
            except subprocess.TimeoutExpired:
                proc.kill()
    finally:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass


def _prepare_private_run_dir(workspace_root: Path, app: str) -> Path:
    """Create a mode-0700 transaction directory so other host users cannot read MRI data."""
    if workspace_root.is_symlink():
        raise RuntimeError(f"Workspace root must not be a symlink: {workspace_root}")
    workspace_root.mkdir(parents=True, exist_ok=True)
    run_dir = Path(tempfile.mkdtemp(prefix=f"{app}-", dir=str(workspace_root)))
    os.chmod(run_dir, 0o700)
    return run_dir


def _cleanup_run_dir(run_dir: Path) -> None:
    def _on_error(_func, path, exc_info):
        logging.warning("Failed to remove scratch path %s: %s", path, exc_info[1])

    shutil.rmtree(run_dir, onerror=_on_error)


def run_webapp_cli(
    executable: Path,
    argv: list[str],
    *,
    run_dir: Path,
    timeout_seconds: int,
    threads: int,
    app_label: str,
) -> tuple[str, str]:
    """Execute the verified webapp CLI with isolated scratch env and hard timeout."""
    tmp_dir = run_dir / "tmp"
    home_dir = run_dir / "home"
    tmp_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    home_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(tmp_dir, 0o700)
    os.chmod(home_dir, 0o700)

    env = os.environ.copy()
    env["ORT_DISABLE_TELEMETRY"] = "1"
    # The thread default of CLIs whose scanner.json has no {threads} argument.
    env["SLURM_CPUS_PER_TASK"] = str(threads)
    env["TMPDIR"] = str(tmp_dir)
    env["TEMP"] = str(tmp_dir)
    env["TMP"] = str(tmp_dir)
    env["HOME"] = str(home_dir)

    cmd = [str(executable), *argv]
    logging.info("Running webapp CLI: %s", " ".join(cmd))
    popen_kwargs: dict[str, Any] = {
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
        "env": env,
    }
    if os.name == "posix":
        popen_kwargs["start_new_session"] = True

    proc = subprocess.Popen(cmd, **popen_kwargs)
    try:
        stdout, stderr = proc.communicate(timeout=timeout_seconds)
    except subprocess.TimeoutExpired as exc:
        _kill_process_group(proc)
        raise WebappCliError(
            f"{app_label} timed out after {timeout_seconds}s", returncode=None
        ) from exc

    for line in stderr.splitlines():
        if line.strip():
            logging.info("%s: %s", app_label, line)
    if proc.returncode != 0:
        tail = [line.strip() for line in stderr.splitlines() if line.strip()]
        detail = tail[-1] if tail else "no stderr output"
        raise WebappCliError(
            f"{app_label} exited with status {proc.returncode}: {detail}",
            returncode=proc.returncode,
        )
    return stdout, stderr


def _send_images(connection: Any, images: list[Any], label: str) -> None:
    for start in range(0, len(images), SEND_CHUNK_SIZE):
        chunk = images[start : start + SEND_CHUNK_SIZE]
        logging.info(
            "Sending %s images %d-%d/%d",
            label,
            start + 1,
            start + len(chunk),
            len(images),
        )
        connection.send_image(chunk)


def _prepare_frame_stack(
    profile: dict[str, Any],
    descriptor: dict[str, Any],
    options: dict[str, Any],
    volumes: list[PreparedVolume],
    metadata: Any,
    mrd_mod: Any,
) -> tuple[Any, dict[str, Any]]:
    """Combine the frames and read the CLI options that depend on the protocol."""
    sources = [image for volume in volumes for image in volume.sources]
    _validate_uniform_group_metadata(sources, mrd_mod)
    if _calibration_signature(sources[0], mrd_mod)[1]:
        raise ValueError("Images with a nonzero RescaleIntercept cannot be fitted")
    try:
        stack = qmr.build_frame_stack(
            volumes,
            profile["input"]["frames"],
            order_by=qmr.resolve_order_by(profile, options, descriptor),
            metadata=metadata,
            read_meta=lambda image: _meta_from_image(image, mrd_mod),
            overrides=qmr.operator_frame_values(profile, options, descriptor),
        )
        resolved = qmr.derive_options(
            profile, options, descriptor, {profile["input"]["role"]: stack}
        )
    except qmr.MissingQuantityError as exc:
        raise ValueError(qmr.operator_hint(profile, exc)) from exc
    _check_derived_options(descriptor, options, resolved)
    logging.info("Combined %d frames", len(stack.volumes))
    return stack, resolved


def _check_required_options(profile: dict[str, Any], options: dict[str, Any]) -> None:
    """Stop when the operator did not enter a value that has no safe default."""
    missing = [
        spec["expose"]["label"]
        for name, spec in (profile.get("options") or {}).items()
        if spec.get("expose", {}).get("required") and name not in options
    ]
    if missing:
        raise ValueError(
            f"{profile['app']} needs a value that was not entered: {', '.join(missing)}"
        )


def _check_derived_options(
    descriptor: dict[str, Any], options: dict[str, Any], resolved: dict[str, Any]
) -> None:
    for opt in descriptor.get("options", []):
        if opt["name"] in resolved:
            _validate_option_value(
                opt, resolved[opt["name"]], f"runtime.options.{opt['name']}"
            )
    logging.info(
        "Options from the protocol: %s",
        json.dumps({name: resolved[name] for name in resolved if name not in options}),
    )


def process_profile(
    connection: Any,
    config: Any,
    metadata: Any,
    profile_path: str | Path,
    *,
    adapter_file: str | Path | None = None,
    check_output: Callable[..., None] | None = None,
    mrd_mod: Any = None,
) -> None:
    """Generic ISMRMRD process() entrypoint driven by profile + scanner.json.

    ``check_output(inputs, artifacts, options, run_dir)`` lets an adapter look at
    the files of the CLI by role. If it raises, no derived series is sent.
    """
    mrd_mod = mrd_mod or ismrmrd
    if mrd_mod is None:
        raise RuntimeError("ismrmrd module is required at OpenRecon runtime")

    profile_file = Path(profile_path)
    run_dir: Path | None = None
    try:
        profile_bytes = profile_file.read_bytes()
        profile = json.loads(profile_bytes.decode("utf-8"))
        validate_profile(profile)
        expected_descriptor_sha = resolve_expected_descriptor_sha256(profile)
        install_dir = Path(profile["install_dir"])
        descriptor = load_and_verify_descriptor(
            install_dir / "scanner.json",
            expected_sha256=expected_descriptor_sha,
            expected_target="linux-x64",
            expected_app=profile["app"],
            expected_operation=profile["operation"],
        )
        validate_profile(profile, descriptor)
        executable = (install_dir / descriptor["executable"]).resolve()
        if (
            not executable.is_relative_to(install_dir.resolve())
            or not executable.is_file()
        ):
            raise RuntimeError(
                f"Resolved webapp executable is missing or escapes {install_dir}: "
                f"{executable}"
            )

        send_original, resolved_options = resolve_runtime_options(
            profile, descriptor, config
        )

        is_multi = profile["input"]["stream"] == multi_input.STREAM
        groups: dict[tuple[int, str, int, int, int, int, int, int], list[Any]] = {}
        skipped = 0
        for item in connection:
            if item is None:
                break
            if isinstance(item, mrd_mod.Image) and (
                is_multi or int(item.image_type) in (int(mrd_mod.IMTYPE_MAGNITUDE), 0)
            ):
                groups.setdefault(mrd_group_key(item, mrd_mod), []).append(item)
            else:
                skipped += 1

        if not groups:
            raise ValueError("No usable MRD images were received")
        is_dwi = profile["input"]["stream"] == dwi.STREAM
        multi_frame = profile["input"]["stream"] == MULTI_FRAME_STREAM
        reject_multi = bool(profile["input"].get("reject_multiple_groups", True))
        if reject_multi and len(groups) > 1 and not (is_dwi or is_multi or multi_frame):
            raise ValueError(
                f"{profile['app']} accepts a single magnitude volume per transaction; "
                f"received {len(groups)} groups: {sorted(groups)}"
            )

        logging.info(
            "openrecon_webapp app=%s version=%s groups=%d skipped=%d options=%s",
            profile["app"],
            descriptor["version"],
            len(groups),
            skipped,
            json.dumps(resolved_options, sort_keys=True),
        )

        next_series_index = max(key[2] for key in groups) + 1
        software_tag = profile["software_name"]
        min_slices = int(profile["input"].get("min_slices", 2))
        allow_3d = bool(profile["input"].get("allow_explicit_3d", True))

        prepared_volumes: list[PreparedVolume] = []
        multi = None
        if is_multi:
            images = [image for group in groups.values() for image in group]
            groups = {}

            def return_originals() -> None:
                nonlocal next_series_index
                for view in multi_input.original_views(
                    images, sys.modules[__name__], mrd_mod
                ):
                    _send_images(
                        connection,
                        build_original_series(
                            view,
                            next_series_index,
                            software_tag=software_tag,
                            mrd_mod=mrd_mod,
                        ),
                        "original",
                    )
                    next_series_index += 1

            if send_original:
                return_originals()
            multi = multi_input.assemble(
                images,
                metadata,
                profile,
                config,
                resolved_options,
                descriptor=descriptor,
                engine=sys.modules[__name__],
                mrd_mod=mrd_mod,
            )
            if multi.waiting_for:
                if not send_original:
                    return_originals()  # A scan never ends without any images.
                logging.info(multi.waiting_message)
                connection.send_logging(
                    constants.MRD_LOGGING_INFO,
                    f"{software_tag}: {multi.waiting_message}",
                )
                return
            _check_derived_options(descriptor, resolved_options, multi.options)
            resolved_options = multi.options
            prepared_volumes.append(multi.reference)
        dwi_series = None
        if is_dwi:
            images = [image for group in groups.values() for image in group]
            groups = {}
            originals = dwi.raw_original_view(images)
            try:
                dwi_series = dwi.assemble_dwi_series(
                    images,
                    metadata,
                    engine=sys.modules[__name__],
                    min_slices=min_slices,
                    min_volumes=max(
                        int(profile["input"].get("min_volumes", 2)),
                        *(int(i.get("minContrasts", 1)) for i in descriptor["inputs"]),
                    ),
                    require_directions=bool(
                        profile["input"].get("require_directions", True)
                    ),
                    allow_explicit_3d=allow_3d,
                    mrd_mod=mrd_mod,
                )
                originals = dwi_series
                logging.info("Diffusion series: %s", dwi.summary(dwi_series))
                prepared_volumes.append(dwi_series.reference)
            finally:
                # A series this app cannot process is still returned.
                if send_original:
                    _send_images(
                        connection,
                        build_original_series(
                            originals,
                            next_series_index,
                            software_tag=software_tag,
                            mrd_mod=mrd_mod,
                        ),
                        "original",
                    )
                    next_series_index += 1
        if multi_frame and send_original:
            # Sent before any check, so a series this app cannot fit still returns.
            for original in qmr.original_series(groups):
                _send_images(
                    connection,
                    build_original_series(
                        original,
                        next_series_index,
                        software_tag=software_tag,
                        mrd_mod=mrd_mod,
                    ),
                    "original",
                )
                next_series_index += 1
        for group_key in sorted(groups):
            prepared = mrd_images_to_volume(
                groups[group_key],
                min_slices=min_slices,
                allow_explicit_3d=allow_3d,
                mrd_mod=mrd_mod,
            )
            prepared_volumes.append(prepared)
            # Always send restamped originals BEFORE launching the CLI so a
            # crash or timeout can never drop the patient's acquired scan.
            if send_original and not multi_frame:
                _send_images(
                    connection,
                    build_original_series(
                        prepared,
                        next_series_index,
                        software_tag=software_tag,
                        mrd_mod=mrd_mod,
                    ),
                    "original",
                )
                next_series_index += 1

        sidecar: dict[str, Any] | None = None
        input_data: np.ndarray | None = None
        if multi_frame:
            stack, resolved_options = _prepare_frame_stack(
                profile,
                descriptor,
                resolved_options,
                prepared_volumes,
                metadata,
                mrd_mod,
            )
            sidecar = qmr.build_sidecar(stack)
            input_data = stack.data
            # Maps are returned on the slices of the first frame.
            prepared_volumes = stack.volumes[:1]

        _check_required_options(profile, resolved_options)
        workspace_root = Path(profile["runtime"]["workspace_root"])
        timeout_seconds = int(profile["runtime"]["timeout_seconds"])
        threads = int(profile["runtime"].get("threads", 1))
        warning = str(
            profile["runtime"].get("research_warning", DEFAULT_RESEARCH_WARNING)
        ).strip()
        desc_outputs = {out["role"]: out for out in descriptor["outputs"]}
        artifact_roles = {
            out["role"]: grid_qc.artifact_role(out) for out in profile["outputs"]
        }
        requested_roles = [role for role in artifact_roles.values() if role]
        engine_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        profile_sha256 = hashlib.sha256(profile_bytes).hexdigest()
        helper_sha256 = {
            module.__name__: hashlib.sha256(
                Path(module.__file__).read_bytes()
            ).hexdigest()
            for module in HELPER_MODULES
        }
        needs_output_file = _uses_output_file_placeholder(descriptor)

        for prepared in prepared_volumes:
            run_dir = _prepare_private_run_dir(workspace_root, profile["app"])
            run_dir_real = run_dir.resolve()
            input_dir = run_dir / "input"
            output_dir = run_dir / "output"
            input_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            output_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.chmod(input_dir, 0o700)
            os.chmod(output_dir, 0o700)
            output_dir_real = output_dir.resolve()
            out_lstat = output_dir.lstat()
            output_dir_stat = (out_lstat.st_dev, out_lstat.st_ino)

            input_nifti = input_dir / "input.nii.gz"
            report_path = run_dir / "report.json"
            output_file_path = (
                str(output_dir / f"{profile['app']}_output.nii.gz")
                if needs_output_file
                else None
            )

            if multi is not None:
                input_paths = multi.write_inputs(input_dir, nib)
            elif dwi_series is not None:
                input_paths = dwi.write_inputs(
                    dwi_series, input_dir, descriptor, profile["input"]["role"], nib
                )
            else:
                input_paths = {profile["input"]["role"]: str(input_nifti)}
                nifti = nib.Nifti1Image(
                    prepared.volume_xyz if input_data is None else input_data,
                    prepared.affine,
                )
                nifti.header.set_xyzt_units(xyz="mm")
                nifti.set_qform(prepared.affine, code=1)
                nifti.set_sform(prepared.affine, code=1)
                nib.save(nifti, str(input_nifti))
                if sidecar is not None:
                    (input_dir / "input.json").write_text(
                        f"{json.dumps(sidecar, indent=2)}\n", encoding="utf-8"
                    )

            argv = expand_scanner_command(
                descriptor,
                inputs=input_paths,
                output_dir=str(output_dir),
                output_file=output_file_path,
                report_path=str(report_path),
                options=resolved_options,
                threads=threads,
            )
            run_webapp_cli(
                executable,
                argv,
                run_dir=run_dir,
                timeout_seconds=timeout_seconds,
                threads=threads,
                app_label=profile["app"],
            )
            artifact_paths, metrics = resolve_report_artifacts(
                report_path,
                output_dir,
                expected_app=profile["app"],
                expected_operation=profile["operation"],
                requested_roles=requested_roles,
                expected_output_dir_real=output_dir_real,
                expected_output_dir_stat=output_dir_stat,
                expected_run_dir_real=run_dir_real,
                optional_roles=frozenset(
                    artifact_roles[out["role"]] or ""
                    for out in profile["outputs"]
                    if out.get("optional", False)
                ),
                table_roles=(
                    frozenset({"bval", "bvec"})
                    if dwi_series is not None
                    else frozenset()
                ),
                qc_report_roles=frozenset(
                    artifact_roles[out["role"]] or ""
                    for out in profile["outputs"]
                    if out["delivery"] == grid_qc.QC_DELIVERY
                ),
            )

            if check_output is not None:
                check_output(input_paths, artifact_paths, resolved_options, run_dir)

            provenance_params = {
                "app": profile["app"],
                "operation": profile["operation"],
                "webapp_version": descriptor["version"],
                "scanner_descriptor_sha256": expected_descriptor_sha,
                "openrecon_webapp_sha256": engine_sha256,
                "openrecon_profile_sha256": profile_sha256,
                "openrecon_helpers_sha256": helper_sha256,
                "options": resolved_options,
            }
            if dwi_series is not None:
                provenance_params["diffusion"] = dwi.summary(dwi_series)
            if sidecar is not None:
                provenance_params["input_sidecar"] = sidecar
            if metrics:
                provenance_params["cli_metrics"] = metrics
            comment = warning
            if multi is not None:
                provenance_params["inputs"] = multi.provenance()
                comment = multi.comment(warning, metrics)
            processing = openrecon_metadata.processing_metadata(
                software_tag,
                str(adapter_file or __file__),
                provenance_params,
            )

            # Validate every requested output before sending any derived series.
            staged_outputs: list[tuple[str, list[Any]]] = []
            for out_cfg in profile["outputs"]:
                role = out_cfg["role"]
                desc_out = desc_outputs[role]
                artifact_role = artifact_roles[role]
                if artifact_role and artifact_role not in artifact_paths:
                    message = f"{profile['app']} did not produce optional output {role}"
                    logging.warning(message)
                    connection.send_logging(constants.MRD_LOGGING_WARNING, message)
                    continue
                if out_cfg["delivery"] in grid_qc.DELIVERIES:
                    series_images = grid_qc.build_output_series(
                        sys.modules[__name__],
                        artifact_paths[artifact_role] if artifact_role else report_path,
                        prepared,
                        out_cfg,
                        desc_out,
                        source_grids=multi.grids() if multi is not None else None,
                        series_index=next_series_index,
                        software_tag=software_tag,
                        comment=comment,
                        processing=processing,
                        mrd_mod=mrd_mod,
                    )
                    staged_outputs.append((role, series_images))
                    next_series_index += 1
                    continue
                is_4d = out_cfg["delivery"] == dwi.DELIVERY
                out_img = nib.load(str(artifact_paths[role]))
                out_data = np.asarray(
                    out_img.dataobj, dtype=np.float32 if is_4d else np.float64
                )
                expected_shape = (
                    dwi_series.shape
                    if is_4d and dwi_series is not None
                    else prepared.volume_xyz.shape
                )
                if out_data.shape != expected_shape:
                    raise ValueError(
                        f"Output {role!r} shape {out_data.shape} != "
                        f"source shape {expected_shape}"
                    )
                if not np.allclose(out_img.affine, prepared.affine, atol=1e-3):
                    raise ValueError(
                        f"Output {role!r} affine drifted from source affine on "
                        "exact-input output"
                    )
                allow_empty = bool(
                    out_cfg.get(
                        "allow_empty_mask", desc_out.get("allowEmptyMask", False)
                    )
                )
                require_nonzero = bool(
                    out_cfg.get(
                        "require_nonzero_voxels",
                        desc_out.get("requireNonzeroVoxels", True),
                    )
                )
                if is_4d and dwi_series is not None:
                    series_images = dwi.build_dwi_series(
                        out_data,
                        dwi_series,
                        dwi.read_output_bvecs(
                            dwi_series,
                            artifact_paths.get("bvec"),
                            artifact_paths.get("bval"),
                        ),
                        engine=sys.modules[__name__],
                        series_index=next_series_index,
                        suffix=out_cfg["series_suffix"],
                        product=out_cfg["product"],
                        software_tag=software_tag,
                        comment=warning,
                        processing=processing,
                        require_nonzero_voxels=require_nonzero,
                        mrd_mod=mrd_mod,
                    )
                    staged_outputs.append((role, series_images))
                    next_series_index += 1
                    continue
                # Each corrected image keeps the header of the scan it was made from.
                source = prepared
                if multi is not None and "input_role" in out_cfg:
                    source = multi.roles[out_cfg["input_role"]].reference
                if multi is not None and "input_range" in out_cfg:
                    out_data = multi_input.restore_range(
                        out_data, multi.roles, float(out_cfg["input_range"])
                    )
                series_images = build_derived_series(
                    out_data,
                    source,
                    series_index=next_series_index,
                    suffix=out_cfg["series_suffix"],
                    product=out_cfg["product"],
                    delivery=out_cfg["delivery"],
                    software_tag=software_tag,
                    comment=comment,
                    processing=processing,
                    require_nonzero_voxels=require_nonzero,
                    allow_empty_mask=allow_empty,
                    display_max_override=out_cfg.get("display_max"),
                    unit=str(out_cfg.get("unit") or desc_out.get("ucumUnit") or ""),
                    valid_range=qmr.finite_pair(out_cfg.get("valid_range")),
                    window=qmr.finite_pair(out_cfg.get("window")),
                    mrd_mod=mrd_mod,
                )
                if dwi_series is not None:
                    dwi.finish_map_series(
                        series_images, engine=sys.modules[__name__], mrd_mod=mrd_mod
                    )
                staged_outputs.append((role, series_images))
                next_series_index += 1

            if not staged_outputs:
                raise ValueError(f"{profile['app']} produced none of its outputs")
            for role, series_images in staged_outputs:
                _send_images(connection, series_images, role)
            if multi is not None:
                multi.finish()

            _cleanup_run_dir(run_dir)
            run_dir = None

        connection.send_logging(
            constants.MRD_LOGGING_INFO,
            f"{software_tag} ({descriptor['version']}) completed. {warning}",
        )
    except Exception:
        message = traceback.format_exc()
        logging.error(message)
        connection.send_logging(constants.MRD_LOGGING_ERROR, message)
    finally:
        if run_dir is not None:
            _cleanup_run_dir(run_dir)
        connection.send_close()
