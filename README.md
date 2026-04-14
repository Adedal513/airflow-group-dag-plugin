# airflow-grouped-dags

Airflow 3.x plugin that displays DAGs in collapsible groups with last run status indicators.

## Features

- DAGs organized into collapsible accordion groups
- Configurable grouping: YAML config → `group:` tags → fallback to "Other"
- Wildcard patterns (`etl_*`, `report_[12]*`) via fnmatch
- Last DagRun state per DAG (success / failed / running / queued)
- Failed count badge per group — visible without expanding
- Search with auto-expand, Expand/Collapse All
- Zero frontend dependencies — single HTML file, vanilla JS

## Installation

```bash
pip install git+https://github.com/Adedal513/airflow-grouped-dags.git
```

Or for development:

```bash
git clone https://github.com/Adedal513/airflow-grouped-dags.git
cd airflow-grouped-dags
pip install -e ".[dev]"
```

After installation, restart the Airflow api-server. The plugin registers automatically via entry points — no need to copy files into `$AIRFLOW_HOME/plugins/`.

## Configuration

Copy the example config:

```bash
cp groups.yaml.example $AIRFLOW_HOME/groups.yaml
```

Or point to a custom path:

```bash
export GROUPED_DAGS_CONFIG=/path/to/my/groups.yaml
```

### Config format

```yaml
groups:
  ETL Pipelines:
    - "etl_*"          # wildcard — matches etl_orders, etl_customers, ...

  ML & Analytics:
    - ml_train_model    # exact dag_id
    - ml_predict
    - ml_evaluate

  Reporting:
    - "reporting_*"
```

### Grouping priority

1. **YAML config** — if a DAG matches a pattern in the config, it goes to that group. First match wins (YAML order).
2. **Tags** — if a DAG has a tag like `group:System`, it goes to group "System".
3. **Fallback** — everything else goes to "Other".

DAGs matched by config are not checked for tag-based grouping.

## Compatibility

- Apache Airflow 3.0+
- Python 3.9+
- PostgreSQL or any Airflow-supported metadata backend

## Running tests

```bash
pip install -e ".[dev]"
pytest tests/
```

Tests cover the grouping logic only (`grouping.py`) and do not require a running Airflow instance.

## License

MIT