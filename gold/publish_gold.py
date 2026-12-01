"""Publie les versions sauvegardées de Silver dans BigQuery Gold."""

import json
import logging
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from google.cloud import bigquery, storage


CONFIG = json.loads(r'''__SMARTGRID_GOLD_CONFIG__''')
LOG = logging.getLogger(__name__)


def query(client, statement, parameters, timeout=900):
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter(name, kind, value)
                          for name, (kind, value) in parameters.items()],
        labels={"pipeline": "publish_gold"},
    )
    return client.query(statement, job_config=config).result(timeout=timeout)


@dag(
    dag_id="publish_gold",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["smartgrid", "gold"],
)
def smartgrid_publish_gold():
    @task
    def publish():
        started_at = datetime.now(timezone.utc)
        client = bigquery.Client(project=CONFIG["project"], location=CONFIG["region"])
        parameters = {
            "run_id": ("STRING", get_current_context()["run_id"]),
            "started_at": ("TIMESTAMP", started_at),
        }

        try:
            bucket = storage.Client(project=CONFIG["project"]).bucket(CONFIG["sql_bucket"])
            sql = bucket.blob(CONFIG["sql_object"]).download_as_text(encoding="utf-8", timeout=30)
            rows = query(client, sql, parameters)
            summary = next(iter(rows))
            LOG.info("%d sauvegardes publiées, %d lignes Silver lues, %d lignes Gold écrites",
                     summary.backup_count, summary.rows_read, summary.rows_written)
        except Exception as error:
            try:
                query(client, f"""
                    INSERT INTO `{CONFIG['runs_table']}` (
                      run_id, pipeline_name, step, status, started_at, finished_at, duration_ms, error_message
                    )
                    VALUES (@run_id, 'publish_gold', 'publish', 'FAILED', @started_at, CURRENT_TIMESTAMP(),
                      TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), @started_at, MILLISECOND), @error)
                    """, {**parameters, "error": ("STRING", str(error)[:1500])}, timeout=90)
            except Exception:
                LOG.exception("Impossible d’écrire le statut d’échec Gold")
            raise

    publish()


publish_gold = smartgrid_publish_gold()
