from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any
import shlex

import jinja2
import jinja2.sandbox

from .staging import StagingPlan


def _raise_template_error(message: str) -> None:
    raise ValueError(message)


class TemplateError(ValueError):
    pass


@dataclass
class RenderScope:
    cache_id: str
    requested_file: bool = False
    local_keys: list[str] = field(default_factory=list)

    @property
    def mounts(self) -> tuple[str, ...]:
        mounts = []
        if self.requested_file:
            mounts.append(
                "--mount=type=bind,"
                f"from=neurocontainer-cache,source=/{self.cache_id},"
                f"target=/.neurocontainer-cache/{self.cache_id},readonly"
            )
        mounts.extend(
            f"--mount=type=bind,from={key},source=/,target=/.neurocontainer-local/{key},readonly"
            for key in self.local_keys
        )
        return tuple(dict.fromkeys(mounts))


@dataclass
class RenderContext:
    name: str
    version: str
    arch: str
    variant: str = ""
    original_version: str | None = None
    parallel_jobs: int = 1
    values: dict[str, Any] = field(default_factory=dict)
    options: Any = None
    local_keys: set[str] = field(default_factory=set)
    staging_plan: StagingPlan = field(default_factory=StagingPlan)
    _scope: RenderScope | None = field(default=None, init=False, repr=False)

    @contextmanager
    def mount_scope(self, cache_id: str) -> Iterator[RenderScope]:
        previous_scope = self._scope
        scope = RenderScope(cache_id)
        self._scope = scope
        try:
            yield scope
        finally:
            self._scope = previous_scope

    def __getattr__(self, key: str) -> Any:
        if key == "original_version":
            return self.original_version or self.version
        if key in self.values:
            return self.values[key]
        raise AttributeError(key)

    def has_local(self, key: str) -> bool:
        return key in self.local_keys

    def get_local(self, key: str) -> str:
        if key not in self.local_keys:
            raise TemplateError(f"local context not available: {key}")
        if self._scope is not None:
            self._scope.local_keys.append(key)
        return f"/.neurocontainer-local/{key}"

    def get_file(self, name: str) -> str:
        cache_id = self._scope.cache_id if self._scope is not None else None
        try:
            path = self.staging_plan.file_path(name, cache_id)
        except KeyError as exc:
            raise TemplateError(f"declared file not available: {name}") from exc
        if self._scope is not None:
            self._scope.requested_file = True
        return path


def rewrite_legacy_self(source: str, environment: jinja2.Environment) -> str:
    """Alias legacy method access inside Jinja without rewriting literal assets."""
    tokens = list(environment.lex(source))
    output = []
    for index, (_, kind, value) in enumerate(tokens):
        if kind == "name" and value == "self":
            following = next(
                (
                    (next_kind, next_value)
                    for _, next_kind, next_value in tokens[index + 1 :]
                    if next_kind != "whitespace"
                ),
                None,
            )
            if following == ("operator", "."):
                value = "template"
        output.append(value)
    return "".join(output)


class _RecipeSandboxedEnvironment(jinja2.sandbox.ImmutableSandboxedEnvironment):
    """Sandboxed Jinja2 environment that blocks dunder/private attribute access."""

    def is_safe_attribute(self, obj: Any, attr: str, value: Any) -> bool:
        if attr.startswith("_"):
            return False
        return super().is_safe_attribute(obj, attr, value)


class TemplateRenderer:
    def __init__(self) -> None:
        self.env = _RecipeSandboxedEnvironment(undefined=jinja2.StrictUndefined)
        self.env.filters["shellwords"] = shlex.split
        self.builtin_method = None

    def make_namespace(self, context: RenderContext) -> dict[str, Any]:
        namespace = {
            "context": context,
            "local": context,
            "arch": context.arch,
            "parallel_jobs": context.parallel_jobs,
            "get_file": context.get_file,
            "has_local": context.has_local,
            "get_local": context.get_local,
        }
        namespace.update(context.values)
        if self.builtin_method is not None:
            namespace["template"] = self.builtin_method
            namespace["raise"] = _raise_template_error
        return namespace

    def render_string(self, value: str, context: RenderContext) -> str:
        try:
            if self.builtin_method is not None:
                value = rewrite_legacy_self(value, self.env)
                for _ in range(20):
                    rendered = (
                        self.env.overlay(undefined=jinja2.Undefined)
                        .from_string(value)
                        .render(**self.make_namespace(context))
                    )
                    if "{{" not in rendered or rendered == value:
                        return rendered
                    value = rewrite_legacy_self(rendered, self.env)
                raise TemplateError("template rendering exceeded 20 nested passes")
            return self.env.from_string(value).render(**self.make_namespace(context))
        except jinja2.TemplateError as exc:
            raise TemplateError(str(exc)) from exc

    def render_condition(self, condition: str, context: RenderContext) -> bool:
        rendered = self.render_string("{{ " + condition + " }}", context).strip()
        return rendered == "True"

    def render_value(self, value: Any, context: RenderContext) -> Any:
        if isinstance(value, str):
            return self.render_string(value, context)
        if isinstance(value, list):
            return [self.render_value(item, context) for item in value]
        if isinstance(value, dict):
            if "try" in value and isinstance(value["try"], list):
                for option in value["try"]:
                    if not isinstance(option, dict):
                        continue
                    condition = option.get("condition")
                    if isinstance(condition, str) and self.render_condition(
                        condition, context
                    ):
                        return self.render_value(option.get("value"), context)
                raise TemplateError("no try condition matched")
            return {
                str(self.render_value(key, context)): self.render_value(item, context)
                for key, item in value.items()
            }
        return value
