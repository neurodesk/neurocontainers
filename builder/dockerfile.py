from __future__ import annotations

import json
import re
from typing import Any

from .ir import (
    Copy,
    Definition,
    Directive,
    Entrypoint,
    Env,
    From,
    Install,
    Run,
    RunWithMounts,
    User,
    Workdir,
)


def _indent_run_instruction(string: str, indent: int = 4) -> str:
    out: list[str] = []
    lines = [line.rstrip() for line in string.splitlines() if line.strip()]
    for index, line in enumerate(lines):
        is_last_line = index == len(lines) - 1
        already_cont = line.startswith(("&&", "&", "||", "|", "fi"))
        is_comment = line.startswith("#")
        previous_cont = lines[index - 1].endswith("\\") or lines[index - 1].startswith(
            "if"
        )
        if index:
            if not already_cont and not previous_cont and not is_comment:
                line = "&& " + line
            if not already_cont and previous_cont:
                line = " " * (indent + 3) + line
            else:
                line = " " * indent + line
        if not is_last_line and not line.endswith("\\") and not is_comment:
            line += " \\"
        out.append(line)
    return "\n".join(out)


def _json_save_command(spec: dict[str, Any]) -> str:
    text = json.dumps(spec, indent=2)
    text = text.replace("\\", "\\\\")
    text = text.replace("(", "\\(").replace(")", "\\)")
    text = " \\\n".join(text.splitlines())
    text = text.replace("%", "%%")
    text = text.replace("'", "'\"'\"'")
    return f"printf '{text}' > /.reproenv.json"


def _install_command(
    pkg_manager: str, packages: tuple[str, ...], opts: str | None = None
) -> str:
    if pkg_manager == "apt":
        sorted_packages = sorted(packages)
        opts = "-q --no-install-recommends" if opts is None else opts
        return "\n".join(
            (
                "apt-get update -qq",
                f"apt-get install -y {opts} \\",
                "    " + " \\\n    ".join(sorted_packages),
                "rm -rf /var/lib/apt/lists/*",
            )
        )
    if pkg_manager in {"yum", "rpm"}:
        sorted_packages = sorted(packages)
        opts = "-q" if opts is None else opts
        return "\n".join(
            (
                f"yum install -y {opts} \\",
                "    " + " \\\n    ".join(sorted_packages),
                "yum clean all",
                "rm -rf /var/cache/yum/*",
            )
        )
    raise ValueError(f"unsupported package manager: {pkg_manager}")


_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_IMAGE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]*$")
_PLATFORM_RE = re.compile(r"^[a-z0-9]+/[a-z0-9]+(?:/[a-z0-9]+)?$")
_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_USER_RE = re.compile(
    r"^(?:[A-Za-z_][A-Za-z0-9_.-]*|[0-9]+|\$\{[A-Za-z_][A-Za-z0-9_]*\})"
    r"(?::(?:[A-Za-z_][A-Za-z0-9_.-]*|[0-9]+|\$\{[A-Za-z_][A-Za-z0-9_]*\}))?$"
)


def _validate_single_line(value: str, label: str) -> str:
    if any(ch in value for ch in ("\r", "\n", "\x00")):
        raise ValueError(f"{label} cannot contain newlines or NUL bytes: {value!r}")
    return value


def _validate_user(user: str) -> str:
    if not _USER_RE.fullmatch(user):
        raise ValueError(f"unsafe USER directive value: {user!r}")
    return user


def _render_env(values: dict[str, str]) -> list[str]:
    if not values:
        return []
    keys = list(values)
    for key in keys:
        if not _ENV_KEY_RE.fullmatch(key):
            raise ValueError(f"invalid ENV key: {key!r}")
        _validate_single_line(str(values[key]), f"ENV value for {key}")
    if len(keys) == 1:
        key = keys[0]
        return [f'ENV {key}="{values[key]}"']
    lines = []
    for index, key in enumerate(keys):
        suffix = " \\" if index < len(keys) - 1 else ""
        prefix = "ENV " if index == 0 else "    "
        lines.append(f'{prefix}{key}="{values[key]}"{suffix}')
    return lines


def render_directive(directive: Directive, pkg_manager: str = "apt") -> list[str]:
    if isinstance(directive, From):
        if not directive.image:
            raise ValueError("FROM image cannot be empty")
        if not _IMAGE_REF_RE.fullmatch(directive.image):
            raise ValueError(f"invalid FROM image reference: {directive.image!r}")
        if directive.platform and not _PLATFORM_RE.fullmatch(directive.platform):
            raise ValueError(f"invalid FROM platform: {directive.platform!r}")
        if directive.alias and not _ALIAS_RE.fullmatch(directive.alias):
            raise ValueError(f"invalid FROM alias: {directive.alias!r}")
        platform = f"--platform={directive.platform} " if directive.platform else ""
        alias = f" AS {directive.alias}" if directive.alias else ""
        return [f"FROM {platform}{directive.image}{alias}"]
    if isinstance(directive, Env):
        return _render_env(directive.values)
    if isinstance(directive, Install):
        command = _indent_run_instruction(
            _install_command(pkg_manager, directive.packages, directive.opts)
        )
        return [_indent_run_instruction(f"RUN {command}")]
    if isinstance(directive, Run):
        return [_indent_run_instruction(f"RUN {directive.command.strip()}")]
    if isinstance(directive, RunWithMounts):
        prefix = " ".join(directive.mounts)
        return [_indent_run_instruction(f"RUN {prefix} {directive.command.strip()}")]
    if isinstance(directive, Copy):
        if not directive.sources:
            raise ValueError("COPY requires at least one source")
        if directive.from_stage and not _ALIAS_RE.fullmatch(directive.from_stage):
            raise ValueError(f"invalid COPY --from stage: {directive.from_stage!r}")
        parts = [
            _validate_single_line(part, "COPY path")
            for part in (*directive.sources, directive.destination)
        ]
        prefix = (
            f"COPY --from={directive.from_stage}" if directive.from_stage else "COPY"
        )
        encoded = ", \\\n      ".join(json.dumps(part) for part in parts)
        return [f"{prefix} [{encoded}]"]
    if isinstance(directive, Workdir):
        path = _validate_single_line(directive.path, "WORKDIR")
        return [f"WORKDIR {path}"]
    if isinstance(directive, User):
        user = _validate_user(directive.user)
        return [f"USER {user}"]
    if isinstance(directive, Entrypoint):
        command = _validate_single_line(directive.command, "ENTRYPOINT")
        return [f"ENTRYPOINT [{json.dumps(command)}]"]
    raise TypeError(f"unsupported directive: {directive!r}")


def _instruction_records(
    directive: Directive, pkg_manager: str = "apt"
) -> list[dict[str, Any]]:
    if isinstance(directive, From):
        kwds = {"base_image": directive.image}
        if directive.platform:
            kwds["platform"] = directive.platform
        if directive.alias:
            kwds["alias"] = directive.alias
        return [{"name": "from_", "kwds": kwds}]
    if isinstance(directive, Env):
        return [{"name": "env", "kwds": dict(directive.values)}]
    if isinstance(directive, Install):
        install = {
            "name": "install",
            "kwds": {"pkgs": list(directive.packages), "opts": directive.opts},
        }
        run = {
            "name": "run",
            "kwds": {
                "command": _indent_run_instruction(
                    _install_command(pkg_manager, directive.packages, directive.opts)
                )
            },
        }
        return [install, run]
    if isinstance(directive, Run):
        return [{"name": "run", "kwds": {"command": directive.command}}]
    if isinstance(directive, RunWithMounts):
        command = " ".join((*directive.mounts, directive.command.strip()))
        return [{"name": "run", "kwds": {"command": command}}]
    if isinstance(directive, Copy):
        source = [*directive.sources, directive.destination]
        kwds = {"source": source, "destination": directive.destination}
        if directive.from_stage:
            kwds["from_stage"] = directive.from_stage
        return [
            {
                "name": "copy",
                "kwds": kwds,
            }
        ]
    if isinstance(directive, Workdir):
        return [{"name": "workdir", "kwds": {"path": directive.path}}]
    if isinstance(directive, User):
        return [{"name": "user", "kwds": {"user": directive.user}}]
    if isinstance(directive, Entrypoint):
        return [{"name": "entrypoint", "kwds": {"args": [directive.command]}}]
    raise TypeError(f"unsupported directive: {directive!r}")


def render_dockerfile(definition: Definition) -> str:
    lines = ["# Generated by Neurodocker and Reproenv.", ""]
    created_users = {"root"}
    current_user = "root"
    for directive in definition.directives:
        if isinstance(directive, User):
            user = _validate_user(directive.user)
            rendered = []
            if user not in created_users:
                rendered.append(
                    f'RUN test "$(getent passwd {user})" \\\n'
                    f"    || useradd --no-user-group --create-home --shell /bin/bash {user}"
                )
                created_users.add(user)
            rendered.append(f"USER {user}")
            current_user = user
        else:
            rendered = render_directive(directive, definition.pkg_manager)
        if rendered:
            lines.extend(rendered)
    records: list[dict[str, Any]] = []
    for directive in definition.directives:
        records.extend(_instruction_records(directive, definition.pkg_manager))
    spec = {
        "pkg_manager": definition.pkg_manager,
        "existing_users": ["root"],
        "instructions": records,
    }
    lines.extend(
        [
            "",
            "# Save specification to JSON.",
        ]
    )
    if current_user != "root":
        lines.append("USER root")
    lines.append(f"RUN {_json_save_command(spec)}")
    if current_user != "root":
        lines.append(f"USER {current_user}")
    lines.append("# End saving to specification to JSON.")
    output = "\n".join(lines).strip()
    if definition.fix_locale_def:
        rendered_lines = output.split("\n")
        for index, line in enumerate(rendered_lines):
            if "localedef" in line:
                rendered_lines[index] = ""
                break
        output = "\n".join(rendered_lines)
    return output
