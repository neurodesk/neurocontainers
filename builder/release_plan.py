from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Mapping

from .shared_inputs import SharedInputs


# Every top-level field accepted by ContainerRecipe must be assigned a role here.
# The focused completeness test makes schema growth an explicit release-policy
# decision instead of silently treating a new field as metadata-only.
TOP_LEVEL_FIELD_TIERS: dict[str, frozenset[str]] = {
    "name": frozenset({"candidate"}),
    "version": frozenset({"candidate"}),
    "architectures": frozenset({"candidate"}),
    "build": frozenset({"candidate"}),
    "variants": frozenset({"candidate"}),
    "build_default": frozenset({"candidate"}),
    "auto_update": frozenset({"source_only"}),
    "icon": frozenset({"catalog"}),
    "domains": frozenset({"catalog"}),
    "copyright": frozenset({"source_only"}),
    "readme": frozenset({"source_only"}),
    "readme_url": frozenset({"source_only"}),
    "structured_readme": frozenset({"source_only"}),
    "files": frozenset({"candidate"}),
    "deploy": frozenset({"candidate", "catalog"}),
    "tests": frozenset({"candidate"}),
    "categories": frozenset({"metadata"}),
    "show_in_menu": frozenset({"metadata"}),
    "show_in_applist": frozenset({"metadata"}),
    "gui_apps": frozenset({"metadata"}),
    "prefetch": frozenset({"candidate"}),
    "apptainer_args": frozenset({"metadata"}),
    "draft": frozenset({"source_only"}),
    "description": frozenset({"source_only"}),
    "options": frozenset({"candidate"}),
    "variables": frozenset({"candidate"}),
    "epoch": frozenset({"candidate"}),
}

# Fields outside these proven non-image groups remain candidate-required.
ENABLED_SOURCE_ONLY_FIELDS = frozenset({"auto_update", "copyright", "draft"})
ENABLED_CATALOG_FIELDS = frozenset({"icon", "domains"})
DOCUMENTATION_FIELDS = frozenset({"readme", "readme_url", "structured_readme"})
KNOWN_NON_IMAGE_FILES = frozenset({"fulltest.yaml"})

# A recipe may only leave recipes/ through this manifest. Removal is otherwise
# indistinguishable from an accidental deletion, and the planner has no recipe
# left to classify.
RETIREMENT_MANIFEST = "workflows/retired_recipes.yaml"


def parse_retirements(document: object) -> dict[str, str]:
    """Read retired recipe names and where each one went.

    The manifest is repository-authored data read as plain YAML, never
    rendered, so it carries the same trust as the rest of release policy.
    """
    if document is None:
        return {}
    if not isinstance(document, Mapping):
        raise ValueError(f"{RETIREMENT_MANIFEST} must be a YAML mapping")
    entries = document.get("retired", [])
    if not isinstance(entries, list):
        raise ValueError(f"{RETIREMENT_MANIFEST} must map 'retired' to a list")
    retired: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, Mapping):
            raise ValueError(f"Every {RETIREMENT_MANIFEST} entry must be a mapping")
        name = entry.get("recipe")
        reason = entry.get("reason")
        if not isinstance(name, str) or Path(name).name != name or name in {".", ".."}:
            raise ValueError(
                f"{RETIREMENT_MANIFEST} entries need a plain 'recipe' directory name"
            )
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"Retiring {name} requires a non-empty 'reason'")
        if name in retired:
            raise ValueError(f"{RETIREMENT_MANIFEST} lists {name} twice")
        successor = entry.get("superseded_by", "")
        if not isinstance(successor, str):
            raise ValueError(f"'superseded_by' for {name} must be a recipe name")
        validate_retired_catalog(name, entry.get("catalog", {}))
        retired[name] = successor
    return retired


def validate_retired_catalog(name: str, catalog: object) -> None:
    """Check the catalog fields that outlive a retired recipe."""
    if not isinstance(catalog, Mapping):
        raise ValueError(f"'catalog' for {name} must be a mapping")
    for field, value in catalog.items():
        if field in {"citation", "description"}:
            valid = isinstance(value, str) and bool(value.strip())
        elif field == "categories":
            valid = (
                isinstance(value, list)
                and bool(value)
                and all(isinstance(item, str) and item.strip() for item in value)
            )
        else:
            raise ValueError(f"'catalog' for {name} has unknown field {field!r}")
        if not valid:
            raise ValueError(f"'catalog.{field}' for {name} is empty or malformed")


def literal_categories(recipe: Mapping[str, object]) -> list[str] | None:
    """Return categories that the catalog can publish without executing Jinja."""
    value = recipe.get("categories", [])
    if not isinstance(value, list) or not all(
        isinstance(item, str) and not any(token in item for token in ("{{", "{%", "{#"))
        for item in value
    ):
        return None
    return value


def _passive_documentation(value: object) -> bool:
    """Allow prose and simple context substitutions, not template side effects."""
    if isinstance(value, str):
        prose = re.sub(
            r"{{\s*(?:context\.(?:name|version|original_version|arch|variant)|arch)\s*}}",
            "",
            value,
        )
        return not any(token in prose for token in ("{{", "{%", "{#"))
    if isinstance(value, Mapping):
        return all(
            _passive_documentation(key) and _passive_documentation(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return all(_passive_documentation(item) for item in value)
    return True


def non_image_fields(recipe: Mapping[str, object]) -> set[str]:
    """Return top-level fields in *recipe* that do not affect the built image."""
    fields = set(ENABLED_SOURCE_ONLY_FIELDS | ENABLED_CATALOG_FIELDS)
    for field in DOCUMENTATION_FIELDS:
        if _passive_documentation(recipe.get(field)):
            fields.add(field)
    if literal_categories(recipe) is not None:
        fields.add("categories")
    return fields


def build_input_recipe(recipe: Mapping[str, object]) -> dict[str, object]:
    """Project a recipe to top-level fields that can affect the built image."""
    ignored = non_image_fields(recipe)
    return {key: value for key, value in recipe.items() if key not in ignored}


@dataclass(frozen=True)
class RecipeDecision:
    recipe: str
    action: str
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class ReleasePlan:
    decisions: tuple[RecipeDecision, ...]

    @property
    def changed_recipes(self) -> list[str]:
        """Recipes still present at head. CI validates each one by path."""
        return [
            decision.recipe
            for decision in self.decisions
            if decision.action != "retired"
        ]

    @property
    def retired_recipes(self) -> list[str]:
        return [
            decision.recipe
            for decision in self.decisions
            if decision.action == "retired"
        ]

    @property
    def candidate_recipes(self) -> list[str]:
        return [
            decision.recipe
            for decision in self.decisions
            if decision.action == "candidate"
        ]

    @property
    def source_only_recipes(self) -> list[str]:
        return [
            decision.recipe
            for decision in self.decisions
            if decision.action == "source_only"
        ]

    def as_dict(self) -> dict[str, object]:
        return {
            "schema_version": 1,
            "changed_recipes": self.changed_recipes,
            "candidate_recipes": self.candidate_recipes,
            "source_only_recipes": self.source_only_recipes,
            "retired_recipes": self.retired_recipes,
            "decisions": [
                {
                    "recipe": decision.recipe,
                    "action": decision.action,
                    "reasons": list(decision.reasons),
                }
                for decision in self.decisions
            ],
        }


def recipe_names_from_paths(paths: list[str]) -> list[str]:
    recipes = {
        parts[1]
        for path in paths
        if len(parts := PurePosixPath(path).parts) >= 3 and parts[0] == "recipes"
    }
    return sorted(recipes)


def _changed_top_level_fields(
    base: Mapping[str, object], head: Mapping[str, object]
) -> set[str]:
    return {
        key
        for key in set(base) | set(head)
        if key not in base or key not in head or base[key] != head[key]
    }


def plan_recipe_changes(
    changed_paths: list[str],
    base_recipes: Mapping[str, Mapping[str, object] | None],
    head_recipes: Mapping[str, Mapping[str, object] | None],
    retired: Mapping[str, str] | None = None,
    *,
    shared_dependencies: Mapping[str, SharedInputs] | None = None,
) -> ReleasePlan:
    """Classify recipe changes without rendering or executing head-authored data.

    Projection equality here means behavioural equivalence for release policy,
    not byte equality of a hypothetical rebuilt image. The current image embeds
    raw build.yaml and README.md; a source-only verdict deliberately preserves
    the already-published artifact instead of rebuilding those provenance files.
    """
    decisions: list[RecipeDecision] = []
    retirements = retired or {}
    affected = set(recipe_names_from_paths(changed_paths))
    shared_inputs = (
        {
            name: (
                shared_dependencies[name]
                if shared_dependencies is not None
                else SharedInputs.from_recipe(recipe)
            )
            for name, recipe in head_recipes.items()
        }
        if changed_paths
        else {}
    )
    affected.update(
        name
        for name, inputs in shared_inputs.items()
        if any(inputs.contains(path) for path in changed_paths)
    )
    for recipe in sorted(affected):
        recipe_prefix = f"recipes/{recipe}/"
        relative_paths = {
            path.removeprefix(recipe_prefix)
            for path in changed_paths
            if path.startswith(recipe_prefix)
        }
        base = base_recipes.get(recipe)
        head = head_recipes.get(recipe)
        if head is None:
            if recipe not in retirements:
                raise ValueError(
                    f"Recipe removal or a missing recipes/{recipe}/build.yaml "
                    f"requires an explicit migration: list it in "
                    f"{RETIREMENT_MANIFEST}"
                )
            # Nothing to build or publish. Releases already in releases/ stay
            # served from their own metadata, so the catalog keeps the history.
            decisions.append(RecipeDecision(recipe, "retired", ("recipe-retired",)))
            continue
        if recipe in retirements:
            raise ValueError(
                f"{RETIREMENT_MANIFEST} retires {recipe}, but "
                f"recipes/{recipe}/build.yaml still exists"
            )

        candidate_reasons: list[str] = []
        if any(shared_inputs[recipe].contains(path) for path in changed_paths):
            candidate_reasons.append("shared-build-input-changed")
        source_reasons: list[str] = []
        build_yaml_changed = "build.yaml" in relative_paths
        other_paths = relative_paths - {"build.yaml"} - KNOWN_NON_IMAGE_FILES

        if other_paths:
            candidate_reasons.append("recipe-file-changed")

        if build_yaml_changed:
            if base is None:
                candidate_reasons.append("new-recipe")
            else:
                changed_fields = _changed_top_level_fields(base, head)
                ignored_fields = non_image_fields(base) & non_image_fields(head)
                unknown = changed_fields - TOP_LEVEL_FIELD_TIERS.keys()
                if unknown:
                    candidate_reasons.append("unclassified-field")
                elif not changed_fields:
                    source_reasons.append("yaml-only-change")
                elif changed_fields == {"auto_update"}:
                    source_reasons.append("auto-update-only")
                elif changed_fields <= ENABLED_SOURCE_ONLY_FIELDS:
                    source_reasons.append("source-metadata-only")
                elif changed_fields <= ENABLED_CATALOG_FIELDS:
                    source_reasons.append("catalog-only")
                elif changed_fields <= ignored_fields:
                    source_reasons.append("documentation-or-catalog-only")
                else:
                    candidate_reasons.append("recipe-definition-changed")

        if candidate_reasons:
            decisions.append(
                RecipeDecision(recipe, "candidate", tuple(sorted(candidate_reasons)))
            )
        else:
            if relative_paths <= KNOWN_NON_IMAGE_FILES:
                source_reasons.append("test-only")
            decisions.append(
                RecipeDecision(
                    recipe,
                    "source_only",
                    tuple(sorted(set(source_reasons) or {"non-image-change"})),
                )
            )

    return ReleasePlan(tuple(decisions))
