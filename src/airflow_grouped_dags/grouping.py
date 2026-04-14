"""
DAG grouping logic.

Tried to make at is Airflow independent as possible.
"""

from __future__ import annotations

import fnmatch
from pathlib import Path

import yaml

TAG_PREFIX = "group:"
FALLBACK_GROUP = "Other"

def load_config(path: Path | None) -> dict[str, list[str]]:
    """Load group definitions from a YAML file.
 
    Returns:
        ``{group_name: [patterns]}``.

    """
    if path is None or not path.exists():
        return {}
    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    return data.get("groups", {})


def match_config(dag_id: str, groups: dict[str, list[str]]) -> str | None:
    """Check *dag_id* against every config group's patterns.
 
    Uses :func:`fnmatch.fnmatch` — supports ``*``, ``?``, ``[seq]``.
    First match wins: if a dag_id fits two groups, the one declared
    earlier in the YAML file takes precedence (dict insertion order).
    """
    for group_name, patterns in groups.items():
        for pattern in patterns:
            if fnmatch.fnmatch(dag_id, pattern):
                return group_name
    return None
 
 
def match_tag(tags: list[str]) -> str | None:
    """Return group name from the first tag matching ``group:<name>``.
 
    Prefix comparison is case-insensitive (``Group:X`` works),
    but the returned group name preserves the tag's original casing.
    """
    for tag in tags:
        if tag.lower().startswith(TAG_PREFIX):
            name = tag[len(TAG_PREFIX) :].strip()
            if name:
                return name
    return None
 
 
def resolve_group(
    dag_id: str,
    tags: list[str],
    config_groups: dict[str, list[str]],
) -> tuple[str, str]:
    """Determine which group a DAG belongs to.
 
    Returns ``(group_name, source)`` where *source* is one of
    ``"config"``, ``"tag"``, or ``"fallback"``.
    """
    # Priority 1: YAML config
    group = match_config(dag_id, config_groups)
    if group is not None:
        return group, "config"
 
    # Priority 2: tag "group:<name>"
    group = match_tag(tags)
    if group is not None:
        return group, "tag"
 
    # Priority 3: everything else
    return FALLBACK_GROUP, "fallback"
