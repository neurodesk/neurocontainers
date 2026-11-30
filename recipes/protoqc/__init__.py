"""protoqc: Deterministic, protocol-customisable MRI quality control."""

from .calibrate import calibrate_protocol, load_baseline
from .engine import METRIC_CATALOG, TOOL_VERSION as __version__, assess, assess_path
from .profile import (
    PRESET_NAMES,
    ProfileValidationError,
    get_preset,
    init_profile_from_series,
    load_profile,
    profile_sha256,
    validate_profile_dict,
)

__all__ = [
    "__version__",
    "METRIC_CATALOG",
    "PRESET_NAMES",
    "ProfileValidationError",
    "assess",
    "assess_path",
    "calibrate_protocol",
    "get_preset",
    "init_profile_from_series",
    "load_baseline",
    "load_profile",
    "profile_sha256",
    "validate_profile_dict",
]
