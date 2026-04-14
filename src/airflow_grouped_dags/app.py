from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

from airflow_grouped_dags.grouping import load_config, resolve_group

app = FastAPI()

STATIC_DIR = Path(__file__).parent / "static"

# Helpers

def _config_path() -> Path | None:
    """Resolve config file path.

    Returns:
        Path | None: Config absolute path.
    """
    env = os.environ.get("GROUPED_DAGS_CONFIG")
    if env:
        return Path(env)

    airflow_home = os.environ.get("AIRFLOW_HOME", "/opt/airflow")
    candidate = Path(airflow_home) / "groups.yaml"
    if candidate.exists():
        return candidate

    return None

# Endpoints
@app.get('/', response_class=HTMLResponse)
async def index():
    """Serve the main grouped DAGs page"""
    html_path = STATIC_DIR / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding='utf-8'))


@app.get("/dags", response_class=JSONResponse)
async def get_dags():
    """Return all DAGs, pre-grouped, with last DagRun state."""
    from airflow.models import DagModel, DagRun
    from airflow.utils.session import create_session
    from sqlalchemy import func
    from sqlalchemy.orm import joinedload

    config_groups = load_config(_config_path())

    with create_session() as session:
        # Fetch all active DAGs
        dag_models = (
            session.query(DagModel)
            .options(joinedload(DagModel.tags))
            .filter(DagModel.is_stale == False)
            .all()
        )

        # Subquery: find the max execution_date per dag_id.
        # Then join back to DagRun to get the state of that run.
        latest_date = (
            session.query(
                DagRun.dag_id,
                func.max(DagRun.logical_date).label("max_date"),
            )
            .group_by(DagRun.dag_id)
            .subquery()
        )

        latest_runs = (
            session.query(DagRun.dag_id, DagRun.state)
            .join(
                latest_date,
                (DagRun.dag_id == latest_date.c.dag_id)
                & (DagRun.logical_date == latest_date.c.max_date),
            )
            .all()
        )
        run_states: dict[str, str] = {row.dag_id: row.state for row in latest_runs}

    # Build group response
    all_dags: list[dict[str, Any]] = []
    for dag in dag_models:
        tags = [t.name for t in dag.tags] if dag.tags else []
        all_dags.append({
            "dag_id": dag.dag_id,
            "is_paused": dag.is_paused,
            "owners": dag.owners.split(",") if dag.owners else [],
            "tags": tags,
            "description": dag.description or "",
            "last_run_state": run_states.get(dag.dag_id),
        })

    grouped: dict[str, dict] = {}
    for dag in all_dags:
        group_name, source = resolve_group(dag["dag_id"], dag["tags"], config_groups)

        if group_name not in grouped:
            grouped[group_name] = {"name": group_name, "dags": [], "source": source}
        grouped[group_name]["dags"].append(dag)

    # Sorting
    config_order = list(config_groups.keys())
    result: list[dict] = []

    for name in config_order:
        if name in grouped:
            entry = grouped.pop(name)
            entry["dags"].sort(key=lambda d: d["dag_id"])
            result.append(entry)

    tag_entries = sorted(
        [v for k, v in grouped.items() if k != "Other"],
        key=lambda e: e["name"].lower(),
    )
    for entry in tag_entries:
        entry["dags"].sort(key=lambda d: d["dag_id"])
        result.append(entry)

    if "Other" in grouped:
        other = grouped["Other"]
        other["dags"].sort(key=lambda d: d["dag_id"])
        result.append(other)

    return {"groups": result, "total": len(all_dags)}


@app.get("/config", response_class=JSONResponse)
async def get_config():
    """Return the current YAML config for inspection."""
    path = _config_path()
    return {"config": load_config(path), "path": str(path)}
