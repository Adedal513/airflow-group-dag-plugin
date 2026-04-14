"""
Grouped DAGs Plugin for Apache Airflow 3.x
 
Registers a FastAPI app and an external view that displays
DAGs organized into collapsible, configurable groups.
"""

from __future__ import annotations

from airflow.plugins_manager import AirflowPlugin

from airflow_grouped_dags.app import app as grouped_dags_fastapi_app


class GroupedDagsPlugin(AirflowPlugin):
    name = 'grouped_dags'

    # FastAPI app serves the HTML page and JSON endpoint
    fastapi_apps = [
        {
            'app': grouped_dags_fastapi_app,
            'url_prefix': '/grouped-dags-api',
            'name': 'Grouped DAGs API'
        }
    ]

    # Menu item — appears under Browse in the Airflow navigation
    appbuilder_menu_items = [
        {
            "name": "Grouped DAGs",
            "href": "/grouped-dags-api/",
            "category": "Browse",
        }
    ]