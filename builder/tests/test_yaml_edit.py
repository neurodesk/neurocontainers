from __future__ import annotations

import pytest
import yaml

from builder.yaml_edit import set_scalar


def test_set_scalar_updates_existing_key_preserving_comments_and_quoting() -> None:
    source = (
        "# header comment\n"
        "name: demo\n"
        "version: 1.9  # pinned\n"
        "variables:\n"
        "  upstream: 1.9\n"
    )
    updated = set_scalar(source, None, "version", "1.10")
    updated = set_scalar(updated, "variables", "upstream", "true")

    assert "# header comment" in updated
    assert "# pinned" in updated
    parsed = yaml.safe_load(updated)
    assert parsed["version"] == "1.10"
    assert parsed["variables"]["upstream"] == "true"


def test_set_scalar_inserts_into_block_flow_and_missing_parent_mappings() -> None:
    block_doc = "name: demo\nvariables:\n  existing: 1.0\n"
    block_updated = set_scalar(block_doc, "variables", "added", "2.0")
    assert yaml.safe_load(block_updated)["variables"] == {
        "existing": 1.0,
        "added": "2.0",
    }

    flow_doc = "name: demo\nvariables: {existing: '1.0'}\n"
    flow_updated = set_scalar(flow_doc, "variables", "added", "2.0")
    assert yaml.safe_load(flow_updated)["variables"] == {
        "existing": "1.0",
        "added": "2.0",
    }

    missing_parent = "name: demo\nversion: 1.0.0\n"
    prepended = set_scalar(missing_parent, "variables", "tag", "v1.0.0")
    assert prepended.startswith("variables:\n")
    assert yaml.safe_load(prepended)["variables"] == {"tag": "v1.0.0"}


def test_set_scalar_appends_missing_top_level_key() -> None:
    updated = set_scalar("name: demo\n", None, "version", "1.2.3")
    assert yaml.safe_load(updated) == {"name": "demo", "version": "1.2.3"}


@pytest.mark.parametrize(
    ("doc", "parent", "key", "match"),
    [
        ("- just\n- a\n- list\n", None, "version", "YAML mapping"),
        ("name: demo\nvariables: [a, b]\n", "variables", "tag", "must be a mapping"),
        (
            "name: demo\nvariables:\n  tag: [a, b]\n",
            "variables",
            "tag",
            "must be a scalar",
        ),
        ("name: demo\nversion: [1, 2]\n", None, "version", "must be a scalar"),
    ],
)
def test_set_scalar_rejects_non_mapping_or_non_scalar_targets(
    doc: str, parent: str | None, key: str, match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        set_scalar(doc, parent, key, "1.0.0")
