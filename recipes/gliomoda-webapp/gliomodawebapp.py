#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for GlioMODA (neurodesk/webapps CLI).

Enforces that only scan combinations with an exact bundled GlioMODA model run:
``{t1c}``, ``{t1c, t2f}``, ``{t1c, t1n}``, ``{t1c, t2w}``, ``{t1c, t1n, t2w}``,
and ``{t1c, t2f, t1n, t2w}``. Unsupported three-sequence sets (T1c+FLAIR+T1 and
T1c+FLAIR+T2) are kept in the study store and return only originals while
waiting for the missing fourth sequence, rather than silently dropping a scan.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")

_ALL_ROLES: tuple[str, ...] = ("t1c", "t2f", "t1n", "t2w")
_ROLE_LABELS: dict[str, str] = {
    "t1c": "T1c",
    "t2f": "FLAIR",
    "t1n": "T1",
    "t2w": "T2",
}
SUPPORTED_ROLE_SETS: frozenset[frozenset[str]] = frozenset(
    {
        frozenset({"t1c"}),
        frozenset({"t1c", "t2f"}),
        frozenset({"t1c", "t1n"}),
        frozenset({"t1c", "t2w"}),
        frozenset({"t1c", "t1n", "t2w"}),
        frozenset({"t1c", "t2f", "t1n", "t2w"}),
    }
)


@dataclass
class _UnsupportedSetWaiting(openrecon_webapp.multi_input.MultiInput):
    """Held study set that has no exact bundled GlioMODA model."""

    present_roles: tuple[str, ...] = ()

    @property
    def waiting_message(self) -> str:
        present = "+".join(_ROLE_LABELS.get(role, role) for role in self.present_roles)
        missing = ", ".join(_ROLE_LABELS.get(role, role) for role in self.waiting_for)
        return (
            f"Kept this scan ({self.scan_name}). GlioMODA has no model for "
            f"{present}; refusing to run on a reduced subset. Waiting for "
            f"{missing} to run the 4-sequence model (supported sets with T1c: "
            "T1c, T1c+FLAIR, T1c+T1, T1c+T2, T1c+T1+T2, or all four); no "
            "result yet."
        )


def validate_gliomoda_roles(result: Any) -> Any:
    """Block unsupported scan combinations instead of silently dropping inputs."""
    if result.waiting_for:
        return result
    present = frozenset(result.roles)
    if present in SUPPORTED_ROLE_SETS:
        return result
    ordered_present = tuple(role for role in _ALL_ROLES if role in present)
    missing = [role for role in _ALL_ROLES if role not in present] or ["t1c"]
    return _UnsupportedSetWaiting(
        waiting_for=missing,
        scan_name=result.scan_name,
        present_roles=ordered_present,
    )


def _install_role_set_guard() -> None:
    assemble = openrecon_webapp.multi_input.assemble
    if getattr(assemble, "_gliomoda_role_set_guard", False):
        return

    def guarded_assemble(images, metadata, profile, config, options, **kwargs):
        result = assemble(images, metadata, profile, config, options, **kwargs)
        if profile.get("app") == "gliomoda":
            return validate_gliomoda_roles(result)
        return result

    guarded_assemble._gliomoda_role_set_guard = True  # type: ignore[attr-defined]
    openrecon_webapp.multi_input.assemble = guarded_assemble


def process(connection, config, metadata):
    _install_role_set_guard()
    return openrecon_webapp.process_profile(
        connection,
        config,
        metadata,
        PROFILE_PATH,
        adapter_file=__file__,
    )
