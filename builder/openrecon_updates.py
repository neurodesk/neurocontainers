"""Require update ownership for dependencies installed by the OpenRecon macro."""

import re
from pathlib import Path

import yaml


OPENRECON_PINS = {
    "openrecon_ismrmrd_version": "1.14.2",
    "openrecon_siemens_commit": "055eefc09dfa77fbf11fff85979dea9ef2879ba5",
    "openrecon_python_tools_commit": "17fe6fbf1bb645112e2ad0023eb4f42afb36421e",
    "openrecon_server_commit": "33362f2139701fbf5ea855808a325eb59b7db2ae",
}

OPENRECON_SOURCES = (
    {
        "id": "openrecon_ismrmrd",
        "method": "github_release",
        "repo": "ismrmrd/ismrmrd",
        "target": {"variable": "openrecon_ismrmrd_version", "value": "version"},
    },
    {
        "id": "openrecon_siemens",
        "method": "github_commit",
        "repo": "ismrmrd/siemens_to_ismrmrd",
        "ref": "HEAD",
        "target": {"variable": "openrecon_siemens_commit"},
    },
    {
        "id": "openrecon_python_tools",
        "method": "github_commit",
        "repo": "ismrmrd/ismrmrd-python-tools",
        "ref": "HEAD",
        "target": {"variable": "openrecon_python_tools_commit"},
    },
    {
        "id": "openrecon_server",
        "method": "github_commit",
        "repo": "astewartau/python-ismrmrd-server",
        "ref": "fix/ismrmrd-compatibility",
        "target": {"variable": "openrecon_server_commit"},
    },
)


X86_64_ONLY = re.compile(r"""\s*arch\s*==\s*(["'])x86_64\1\s*""")


def openrecon_includes(recipe: dict) -> list[bool]:
    """Each OpenRecon macro include, and whether a condition limits it to x86_64.

    The condition may sit on the include itself or on an enclosing group or
    macro include.
    """
    root = Path(__file__).resolve().parents[1] / "macros"
    visited = set()
    found = []

    def walk(directives: list, x86_64_only: bool) -> None:
        for directive in directives:
            if not isinstance(directive, dict):
                continue
            limited = x86_64_only or bool(
                X86_64_ONLY.fullmatch(str(directive.get("condition", "")))
            )
            walk(directive.get("group", []), limited)
            include = directive.get("include")
            if not isinstance(include, str):
                continue
            path = (root / include.removeprefix("macros/")).resolve()
            if not path.is_relative_to(root) or path in visited:
                continue
            if path == root / "openrecon/neurodocker.yaml":
                found.append(limited)
                continue
            visited.add(path)
            if path.is_file():
                macro = yaml.safe_load(path.read_text())
                walk(macro.get("directives", []), limited)

    walk(recipe.get("build", {}).get("directives", []), False)
    return found


def uses_openrecon(recipe: dict) -> bool:
    return bool(openrecon_includes(recipe))


def validate_openrecon_policy(recipe: dict) -> None:
    includes = openrecon_includes(recipe)
    if not includes:
        return
    # OpenRecon runs on x86_64 scanner hosts. A recipe that also builds for
    # aarch64 must leave OpenRecon out of that image.
    architectures = recipe.get("architectures") or []
    if architectures != ["x86_64"] and (
        "x86_64" not in architectures or not all(includes)
    ):
        raise ValueError(
            "OpenRecon containers support x86_64 only; other architectures need "
            'condition: arch == "x86_64" on the OpenRecon include'
        )
    policy = recipe.get("auto_update") or {}
    if policy.get("method") != "sources":
        raise ValueError("OpenRecon requires explicit shared dependency sources")
    for required in OPENRECON_SOURCES:
        variable = required["target"]["variable"]
        sources = [
            source
            for source in policy.get("sources", [])
            if source.get("target", {}).get("variable") == variable
        ]
        if len(sources) != 1:
            raise ValueError(f"OpenRecon requires one source targeting {variable}")
        source = sources[0]
        for key in ("method", "repo", "ref"):
            if source.get(key) != required.get(key):
                raise ValueError(
                    f"OpenRecon {variable} requires {key}={required.get(key)}"
                )
        if source["target"].get("value", "value") != required["target"].get(
            "value", "value"
        ):
            raise ValueError(
                f"OpenRecon {variable} selects the wrong observation field"
            )
