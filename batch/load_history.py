"""DAG batch 2015–2017 de SmartGrid Pulse, publié par Terraform."""

import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from string import Template
from time import monotonic, sleep
from urllib.parse import urlparse
from uuid import NAMESPACE_URL, uuid5

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import get_current_context
from google.api_core.exceptions import PreconditionFailed
from google.auth import default as default_credentials
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery, storage


LOG = logging.getLogger(__name__)


def setting(name):
    return os.environ[f"SMARTGRID_{name}"]


def gcs_blob(uri):
    url = urlparse(uri)
    if url.scheme != "gs" or not url.netloc or not url.path.strip("/"):
        raise ValueError(f"URI GCS invalide : {uri}")
    return storage.Client().bucket(url.netloc).blob(url.path.lstrip("/"))


def asset(name):
    return f"{setting('BATCH_ASSETS')}/{name}"


def bq_client():
    return bigquery.Client(project=setting("PROJECT"), location=setting("REGION"))


def query(sql, params=None, timeout=6900):
    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(name, field_type, value)
            for name, (field_type, value) in (params or {}).items()
        ]
    )
    return bq_client().query(sql, job_config=config).result(timeout=timeout)


def render_sql(name):
    return Template(gcs_blob(asset(name)).download_as_text()).substitute(
        stage_table=setting("BATCH_STAGE"),
        reject_stage=setting("REJECT_STAGE"),
        silver_table=setting("SILVER_TABLE"),
        runs_table=f"{setting('OPS_DATASET')}.pipeline_runs",
        reject_table=f"{setting('OPS_DATASET')}.data_quality_rejects",
    )


def utc_now():
    return datetime.now(timezone.utc)


def params_for_run(run):
    return {"run_id": ("STRING", run["run_id"])}


def journal(run, step, status, started, *, metrics=None, uri=None, error=None):
    finished = utc_now()
    details = {
        **(metrics or {}),
        "input_uri": run.get("input_uri"),
        "source_generation": run.get("generation"),
        "airflow_run_id": get_current_context()["run_id"],
    }
    query(
        f"""
        INSERT INTO `{setting('OPS_DATASET')}.pipeline_runs` (
          run_id, pipeline_name, step, status, started_at, finished_at, snapshot_at,
          duration_ms, rows_read, rows_written, rows_rejected, duplicate_rows, gcs_uri,
          backup_status, error_message, metrics
        )
        VALUES (
          @run_id, 'load_history', @step, @status, @started_at, @finished_at,
          @snapshot_at, @duration_ms, @rows_read, @rows_written, @rows_rejected,
          @duplicate_rows, @uri, @backup_status, @error, PARSE_JSON(@metrics)
        )
        """,
        {
            **params_for_run(run),
            "step": ("STRING", step),
            "status": ("STRING", status),
            "started_at": ("TIMESTAMP", started),
            "finished_at": ("TIMESTAMP", finished),
            "snapshot_at": ("TIMESTAMP", details.get("snapshot_at")),
            "duration_ms": ("INTEGER", round((finished - started).total_seconds() * 1000)),
            "rows_read": ("INTEGER", details.get("rows_read")),
            "rows_written": ("INTEGER", details.get("rows_written", details.get("rows_accepted"))),
            "rows_rejected": ("INTEGER", details.get("rows_rejected")),
            "duplicate_rows": ("INTEGER", details.get("duplicate_rows")),
            "uri": ("STRING", uri),
            "backup_status": ("STRING", status if step == "backup_silver" else None),
            "error": ("STRING", str(error)[:1500] if error else None),
            "metrics": ("STRING", json.dumps(details, default=str)),
        },
    )


def log_failure(run, step, started, error):
    try:
        journal(run, step, "FAILED", started, uri=run.get("input_uri"), error=error)
    except Exception:
        LOG.exception("Impossible de consigner l’échec de %s", step)


def checkpoint(run, step):
    return next(
        iter(
            query(
                f"""
                SELECT snapshot_at, rows_written, gcs_uri
                FROM `{setting('OPS_DATASET')}.pipeline_runs`
                WHERE run_id = @run_id AND pipeline_name = 'load_history'
                  AND step = @step AND status = 'SUCCEEDED'
                ORDER BY finished_at DESC
                LIMIT 1
                """,
                {**params_for_run(run), "step": ("STRING", step)},
            )
        ),
        None,
    )


def load_checkpoints():
    return query(
        f"""
        SELECT run_id, step, TO_JSON_STRING(JSON_QUERY(metrics, '$.load')) AS snapshot_json
        FROM `{setting('OPS_DATASET')}.pipeline_runs`
        WHERE pipeline_name = 'load_history' AND status = 'SUCCEEDED'
          AND step IN ('snapshot_input', 'backup_silver')
        QUALIFY ROW_NUMBER() OVER (
          PARTITION BY run_id ORDER BY (step = 'backup_silver') DESC, finished_at DESC
        ) = 1
        ORDER BY finished_at, run_id
        """
    )


def identify_load(source):
    input_uri = f"gs://{source.bucket.name}/{source.name}"
    generation = int(source.generation)
    digest = hashlib.sha256(f"{input_uri}#{generation}".encode()).hexdigest()[:32]
    run_id = f"batch-{digest}"
    root = f"gs://{setting('BATCH_BUCKET')}/batch/{run_id}"
    source_day = source.time_created.astimezone(timezone.utc).date().isoformat()
    return {
        "run_id": run_id,
        "input_uri": input_uri,
        "generation": generation,
        "file_size": source.size,
        "work_root": root,
        "manifest_uri": f"{root}/manifest.json",
        "snapshot_uri": f"{root}/bronze/date={source_day}/input.csv",
    }


def snapshot_input(run):
    started = utc_now()
    try:
        source = gcs_blob(run["input_uri"])
        snapshot = gcs_blob(run["snapshot_uri"])
        if not snapshot.exists():
            try:
                source.bucket.copy_blob(
                    source, snapshot.bucket, snapshot.name, source_generation=run["generation"],
                    if_source_generation_match=run["generation"], if_generation_match=0,
                    preserve_acl=False,
                )
            except PreconditionFailed:
                if not snapshot.exists():
                    raise
        journal(run, "snapshot_input", "SUCCEEDED", started, uri=run["snapshot_uri"],
                metrics={"file_size": run["file_size"], "load": run})
    except Exception as exc:
        log_failure(run, "snapshot_input", started, exc)
        raise


def attempt_id(run):
    context = get_current_context()
    seed = f"{run['run_id']}:{context['run_id']}:{context['task'].task_id}:{context['ti'].try_number}"
    return uuid5(NAMESPACE_URL, seed)


def run_clean_history(run):
    api = "https://run.googleapis.com/v2"
    parent = f"projects/{setting('PROJECT')}/locations/{setting('REGION')}"
    job = f"{parent}/jobs/{setting('BATCH_JOB')}"
    args = [
        "--input", run["snapshot_uri"],
        "--rules", asset("quality_rules.yaml"),
        "--output", f"{run['work_root']}/attempts",
        "--manifest", run["manifest_uri"],
        "--run-id", run["run_id"],
    ]
    credentials, _ = default_credentials(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    with AuthorizedSession(credentials) as session:
        response = session.post(
            f"{api}/{job}:run",
            json={"overrides": {"containerOverrides": [{"name": "clean-history", "args": args}]}},
            timeout=30,
        )
        response.raise_for_status()
        operation = response.json()
        name = operation["name"]
        LOG.info("Lot %s soumis à Cloud Run. Opération %s.", run["run_id"], name)
        deadline = monotonic() + 3900
        while not operation.get("done"):
            if monotonic() >= deadline:
                raise TimeoutError(f"Le job Cloud Run n’a pas terminé dans le délai prévu ({name})")
            sleep(10)
            response = session.get(f"{api}/{name}", timeout=30)
            response.raise_for_status()
            operation = response.json()
    if "error" in operation:
        raise RuntimeError(f"Le job Cloud Run a échoué ({name}) : {operation['error'].get('message', '')}")


def part_files(uri, extension):
    path = urlparse(uri)
    return sorted(
        f"gs://{path.netloc}/{obj.name}"
        for obj in storage.Client().list_blobs(path.netloc, prefix=path.path.lstrip("/") + "/")
        if obj.name.rsplit("/", 1)[-1].startswith("part-") and obj.name.endswith(extension)
    )


def load_staging(uri, table, source_format, extension, count):
    if not count:
        query(f"TRUNCATE TABLE `{table}`")
        return
    files = part_files(uri, extension)
    if not files:
        raise RuntimeError(f"Fichiers de sortie introuvables : {uri}")
    settings = {
        "sourceFormat": source_format,
        "writeDisposition": "WRITE_TRUNCATE_DATA",
        "createDisposition": "CREATE_NEVER",
    }
    if source_format == "PARQUET":
        settings["decimalTargetTypes"] = ["NUMERIC"]
    job_config = bigquery.LoadJobConfig.from_api_repr({"load": settings})
    job = bq_client().load_table_from_uri(files, table, job_config=job_config)
    job.result(timeout=1500)
    if job.output_rows != count:
        raise RuntimeError(f"Nombre de lignes inattendu dans {table}")


@dag(
    dag_id="load_history",
    description="CSV Bronze vers Silver avec qualité, SCD 2 et sauvegarde GCS",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["smartgrid", "batch"],
)
def smartgrid_load_history():
    @task
    def detect_batches():
        started = utc_now()
        reference = gcs_blob(setting("BATCH_INPUT"))
        prefix = reference.name.rsplit("/", 1)[0] + "/"
        input_prefix = f"gs://{reference.bucket.name}/{prefix}"
        detection = {"run_id": get_current_context()["run_id"], "input_uri": input_prefix}
        try:
            sources = sorted(
                (blob for blob in reference.bucket.list_blobs(prefix=prefix)
                 if blob.name.lower().endswith(".csv")),
                key=lambda blob: (blob.time_created, blob.name),
            )
            checkpoints = {row.run_id: row for row in load_checkpoints()}
            interrupted = [json.loads(row.snapshot_json) for row in checkpoints.values()
                           if row.step == "snapshot_input"]
            new = [run for run in map(identify_load, sources) if run["run_id"] not in checkpoints]
            pending = interrupted + new
            journal(detection, "detect_batches", "SUCCEEDED", started, uri=input_prefix,
                    metrics={"files_found": len(sources), "files_pending": len(pending),
                             "files_resumed": len(interrupted)})
            if not pending:
                raise AirflowSkipException("Aucune nouvelle génération de CSV à charger.")
            return pending
        except AirflowSkipException:
            raise
        except Exception as exc:
            log_failure(detection, "detect_batches", started, exc)
            raise

    def normalize_and_validate(run):
        started = utc_now()
        try:
            manifest = gcs_blob(run["manifest_uri"])
            if not manifest.exists():
                run_clean_history(run)
            report = json.loads(manifest.download_as_text())
            if report["run_id"] != run["run_id"]:
                raise RuntimeError("Le manifeste de nettoyage ne correspond pas au lot")
            journal(run, "clean_history", "SUCCEEDED", started, uri=report["output_uri"], metrics=report)
            return report
        except Exception as exc:
            log_failure(run, "clean_history", started, exc)
            raise

    def merge_silver(run, report):
        started = utc_now()
        try:
            output = report["output_uri"]
            load_staging(output + "/accepted", setting("BATCH_STAGE"), "PARQUET", ".parquet",
                         report["rows_accepted"])
            load_staging(output + "/rejects", setting("REJECT_STAGE"), "NEWLINE_DELIMITED_JSON", ".json",
                         report["rows_rejected"])
            journal(run, "load_staging", "SUCCEEDED", started, uri=output, metrics=report)
        except Exception as exc:
            log_failure(run, "load_staging", started, exc)
            raise

        started = utc_now()
        try:
            committed = checkpoint(run, "merge_silver")
            if committed is not None:
                return committed
            query(
                render_sql("merge_silver.sql"),
                {
                    **params_for_run(run),
                    "started_at": ("TIMESTAMP", started),
                    "input_uri": ("STRING", run["snapshot_uri"]),
                    "reject_uri": ("STRING", output + "/rejects"),
                    "rows_read": ("INTEGER", report["rows_read"]),
                    "rows_rejected": ("INTEGER", report["rows_rejected"]),
                    "duplicate_rows": ("INTEGER", report["duplicate_rows"]),
                    "metrics": ("STRING", json.dumps(report)),
                },
            )
            committed = checkpoint(run, "merge_silver")
            if committed is None:
                raise RuntimeError("L'écriture Silver n'a pas de trace de validation")
            journal(run, "merge_job", "SUCCEEDED", started, uri=output,
                    metrics={**report, "rows_written": committed.rows_written,
                             "snapshot_at": committed.snapshot_at})
            return committed
        except Exception as exc:
            log_failure(run, "merge_silver", started, exc)
            raise

    def backup_silver(run, report, merge):
        started = utc_now()
        try:
            root = f"gs://{setting('BATCH_BUCKET')}/silver/batch/run={run['run_id']}/attempt={attempt_id(run).hex}"
            exported_rows = 0
            if merge.rows_written:
                result = query(render_sql("backup_silver.sql"), {
                    **params_for_run(run), "backup_root": ("STRING", root)
                })
                exported_rows = next(iter(result)).rows_exported
                if not merge.rows_written <= exported_rows <= 2 * merge.rows_written:
                    raise RuntimeError("Le nombre de versions sauvegardées est incohérent")
            manifest = {
                "run_id": run["run_id"],
                "source_generation": run["generation"],
                "input_uri": run["input_uri"],
                "snapshot_at": merge.snapshot_at.isoformat(),
                "rows_accepted": report["rows_accepted"],
                "rows_changed": merge.rows_written,
                "rows_exported": exported_rows,
                "backup_root": root,
            }
            gcs_blob(root + "/manifest.json").upload_from_string(
                json.dumps(manifest), content_type="application/json")
            journal(run, "backup_silver", "SUCCEEDED", started, uri=root,
                    metrics={**report, "snapshot_at": merge.snapshot_at,
                             "rows_written": exported_rows})
        except Exception as exc:
            log_failure(run, "backup_silver", started, exc)
            raise

    @task
    def load_pending(pending):
        completed = {row.run_id for row in load_checkpoints() if row.step == "backup_silver"}
        # Sérialise chaque fichier jusqu'à sa sauvegarde, car les deux tables staging sont partagées.
        for run in pending:
            if run["run_id"] in completed:
                continue
            snapshot_input(run)
            report = normalize_and_validate(run)
            merge = merge_silver(run, report)
            backup_silver(run, report, merge)

    load_pending(detect_batches())


load_history = smartgrid_load_history()
