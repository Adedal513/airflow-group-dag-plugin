"""
Tests for airflow_grouped_dags.grouping
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from airflow_grouped_dags.grouping import (
    FALLBACK_GROUP,
    load_config,
    match_config,
    match_tag,
    resolve_group,
)


# Fixtures setting

@pytest.fixture()
def config_groups() -> dict[str, list[str]]:
    """Sample config matching the default groups.yaml.example."""
    return {
        "ETL Pipelines": ["etl_*"],
        "ML & Analytics": ["ml_train_model", "ml_predict", "ml_evaluate"],
        "Reporting": ["reporting_*"],
        "Infrastructure": ["infra_*"],
    }


@pytest.fixture()
def yaml_file(tmp_path: Path) -> Path:
    """Write a minimal groups.yaml to a temp dir and return its path."""
    content = dedent("""\
        groups:
          Alpha:
            - "alpha_*"
          Beta:
            - beta_one
            - beta_two
    """)
    p = tmp_path / "groups.yaml"
    p.write_text(content, encoding="utf-8")
    return p


# Config load test

class TestLoadConfig:
    def test_valid_yaml(self, yaml_file: Path):
        cfg = load_config(yaml_file)
        assert "Alpha" in cfg
        assert cfg["Alpha"] == ["alpha_*"]
        assert cfg["Beta"] == ["beta_one", "beta_two"]

    def test_nonexistent_file(self, tmp_path: Path):
        cfg = load_config(tmp_path / "nope.yaml")
        assert cfg == {}

    def test_none_path(self):
        cfg = load_config(None)
        assert cfg == {}

    def test_empty_file(self, tmp_path: Path):
        p = tmp_path / "empty.yaml"
        p.write_text("", encoding="utf-8")
        assert load_config(p) == {}

    def test_no_groups_key(self, tmp_path: Path):
        p = tmp_path / "other.yaml"
        p.write_text("something_else:\n  - foo\n", encoding="utf-8")
        assert load_config(p) == {}


# ── match_config ──────────────────────────────────────────────

class TestMatchConfig:
    def test_exact_match(self, config_groups):
        assert match_config("ml_train_model", config_groups) == "ML & Analytics"

    def test_wildcard_match(self, config_groups):
        assert match_config("etl_orders", config_groups) == "ETL Pipelines"
        assert match_config("etl_anything", config_groups) == "ETL Pipelines"

    def test_no_match(self, config_groups):
        assert match_config("healthcheck", config_groups) is None

    def test_first_match_wins(self):
        """If a dag_id fits two groups, the earlier group wins."""
        groups = {
            "Group A": ["test_*"],
            "Group B": ["test_special"],
        }
        # "test_special" matches Group A's wildcard first
        assert match_config("test_special", groups) == "Group A"

    def test_empty_config(self):
        assert match_config("anything", {}) is None


# Match tag test

class TestMatchTag:
    def test_basic_tag(self):
        assert match_tag(["group:System"]) == "System"

    def test_case_insensitive_prefix(self):
        assert match_tag(["Group:MyGroup"]) == "MyGroup"
        assert match_tag(["GROUP:Ops"]) == "Ops"

    def test_first_matching_tag(self):
        tags = ["etl", "group:Alpha", "group:Beta"]
        assert match_tag(tags) == "Alpha"

    def test_no_matching_tag(self):
        assert match_tag(["etl", "sales", "v2"]) is None

    def test_empty_tags(self):
        assert match_tag([]) is None

    def test_empty_group_name_ignored(self):
        """A tag like 'group:' (empty name) should not match."""
        assert match_tag(["group:"]) is None
        assert match_tag(["group:  "]) is None

    def test_preserves_casing(self):
        assert match_tag(["group:MyMixedCase"]) == "MyMixedCase"


# Group rsolve test

class TestResolveGroup:
    def test_config_takes_priority(self, config_groups):
        # DAG matches config AND has a group tag — config wins
        name, source = resolve_group(
            "etl_orders", ["group:SomeOtherGroup"], config_groups
        )
        assert name == "ETL Pipelines"
        assert source == "config"

    def test_tag_fallback(self, config_groups):
        # DAG doesn't match config but has a group tag
        name, source = resolve_group(
            "healthcheck", ["group:System"], config_groups
        )
        assert name == "System"
        assert source == "tag"

    def test_other_fallback(self, config_groups):
        # DAG doesn't match config, no group tag
        name, source = resolve_group(
            "misc_job", ["experimental"], config_groups
        )
        assert name == FALLBACK_GROUP
        assert source == "fallback"

    def test_empty_config_with_tag(self):
        name, source = resolve_group("any_dag", ["group:X"], {})
        assert name == "X"
        assert source == "tag"

    def test_empty_everything(self):
        name, source = resolve_group("any_dag", [], {})
        assert name == FALLBACK_GROUP
        assert source == "fallback"
