"""DAG Composer. Terraform insère la configuration lors de la publication."""

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from string import Template
from time import monotonic, sleep
from urllib.parse import urlparse

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import get_current_context
from google.api_core.exceptions import NotFound
from google.auth import default as default_credentials
from google.auth.transport.requests import AuthorizedSession
from google.cloud import aiplatform_v1, bigquery, storage


CONFIG = json.loads(r'''__SMARTGRID_TRAIN_CONFIG__''')
BUCKET = f"gs://{CONFIG['bucket']}"
ASSETS = f"{BUCKET}/assets/{CONFIG['revision']}"
ACTIVE = f"{BUCKET}/ml_release/current.json"
LAST_EVALUATION = f"{BUCKET}/ml_release/last_evaluation.json"
REGION = CONFIG["region"]
PARENT = f"projects/{CONFIG['project']}/locations/{REGION}"
MODEL_ID = "smartgrid-price-h"
LOG = logging.getLogger(__name__)


def now():
    return datetime.now(timezone.utc)


def blob(uri):
    path = urlparse(uri)
    return storage.Client().bucket(path.netloc).blob(path.path.lstrip("/"))


def read_json(uri):
    obj = blob(uri)
    try:
        obj.reload()
    except NotFound:
        return None, 0
    return json.loads(obj.download_as_text(if_generation_match=obj.generation)), int(obj.generation)


def write_json(uri, value, generation):
    blob(uri).upload_from_string(json.dumps(value, allow_nan=False), content_type="application/json",
                                 if_generation_match=generation)


def query(file, parameters=None):
    text = blob(f"{ASSETS}/{file}").download_as_text()
    statement = Template(text).substitute(runs_table=CONFIG["runs_table"])
    job = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter(name, kind, value) for name, (kind, value) in (parameters or {}).items()
    ])
    return bigquery.Client(project=CONFIG["project"], location=REGION).query(statement, job_config=job).result(timeout=900)


def record(step, status, started, selection=None, report=None, *, version=None, uri=None, error=None, decision=None):
    selection, report = selection or {}, report or {}
    context = get_current_context()
    finished = now()
    windows = {key: datetime.fromisoformat(report[key]).replace(tzinfo=timezone.utc)
               for key in ("training_start", "validation_end_exclusive") if key in report}
    query("training_monitoring.sql", {
        "run_id": ("STRING", context["run_id"]), "step": ("STRING", step), "status": ("STRING", status),
        "started_at": ("TIMESTAMP", started), "finished_at": ("TIMESTAMP", finished),
        "duration_ms": ("INTEGER", round((finished - started).total_seconds() * 1000)),
        "snapshot_at": ("TIMESTAMP", selection.get("snapshot_at")),
        "window_start": ("TIMESTAMP", windows.get("training_start")),
        "window_end": ("TIMESTAMP", windows.get("validation_end_exclusive")),
        "rows_read": ("INTEGER", report["training_rows"] + report["validation_rows"] if report else None),
        "gcs_uri": ("STRING", uri), "model_version": ("STRING", version),
        "error": ("STRING", str(error)[:1500] if error else None),
        "metrics": ("STRING", json.dumps({**report, "trial_id": selection.get("trial_id"), "decision": decision,
                                           "silver_table": CONFIG["silver_table"], "code_version": CONFIG["revision"]})),
    })


def record_failure(step, started, error, selection=None, report=None, version=None):
    try:
        record(step, "FAILED", started, selection, report, version=version, error=error)
    except Exception:
        LOG.exception("Impossible de consigner l’échec de %s", step)


def execute_training_job(selection):
    args = [
        "--silver-table", CONFIG["silver_table"], "--snapshot-at", selection["snapshot_at"],
        "--region", REGION, "--features-uri", f"{BUCKET}/ml_features/date={selection['date']}",
        "--output-uri", selection["root"], "--report-uri", selection["report_uri"],
    ]
    if selection["active_predictor"]:
        args.extend(["--active-predictor", selection["active_predictor"]])
    api = "https://run.googleapis.com/v2"
    job = f"{PARENT}/jobs/{CONFIG['training_job']}"
    credentials, _ = default_credentials(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    with AuthorizedSession(credentials) as session:
        response = session.post(
            f"{api}/{job}:run",
            json={"overrides": {"containerOverrides": [{"name": "train-price", "args": args}]}},
            timeout=30,
        )
        response.raise_for_status()
        operation = response.json()
        name = operation["name"]
        LOG.info("Candidat %s soumis à Cloud Run. Opération %s.", selection["trial_id"], name)
        deadline = monotonic() + 3900
        while not operation.get("done"):
            if monotonic() >= deadline:
                raise TimeoutError(f"Le job d’entraînement Cloud Run a dépassé le délai prévu ({name})")
            sleep(10)
            response = session.get(f"{api}/{name}", timeout=30)
            response.raise_for_status()
            operation = response.json()
    if "error" in operation:
        raise RuntimeError(f"Entraînement Cloud Run en échec ({name}) : {operation['error'].get('message', '')}")


def run_training(selection):
    report, _ = read_json(selection["report_uri"])
    if report is None:
        execute_training_job(selection)
        report, _ = read_json(selection["report_uri"])
    if not report or report["snapshot_at"] != selection["snapshot_at"]:
        raise RuntimeError("Le rapport d’entraînement ne correspond pas au point de reprise Silver")
    return report


def register_model(selection, report):
    client = aiplatform_v1.ModelServiceClient(client_options={"api_endpoint": f"{REGION}-aiplatform.googleapis.com"})
    root = f"{PARENT}/models/{MODEL_ID}"
    alias = f"run-{selection['trial_id']}"
    try:
        model = client.get_model(name=f"{root}@{alias}")
    except NotFound:
        request = {
            "parent": PARENT,
            "model": {"display_name": "SmartGrid Pulse - Prix horaire ES", "artifact_uri": report["artifact_uri"],
                      "version_aliases": [alias], "version_description": selection["snapshot_at"],
                      "labels": {"validation": "approved" if report["approved"] else "rejected"},
                      "container_spec": {"image_uri": CONFIG["serving_image"], "health_route": "/health", "predict_route": "/predict",
                                         "ports": [{"container_port": 8080}]}},
        }
        try:
            client.get_model(name=root)
            request["parent_model"] = root
        except NotFound:
            request["model_id"] = MODEL_ID
        client.upload_model(request=request).result(timeout=3600)
        model = client.get_model(name=f"{root}@{alias}")
    if model.artifact_uri.rstrip("/") != report["artifact_uri"].rstrip("/") or not model.version_id:
        raise RuntimeError("La version du registre ne correspond pas au rapport évalué")
    return f"{model.name.split('@')[0]}@{model.version_id}"


@dag(
    dag_id="train_model", schedule="0 5 * * *", start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False, max_active_runs=1, is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}, tags=["smartgrid", "mlops"],
)
def smartgrid_train_model():
    @task
    def select_input():
        started = now()
        try:
            return training_input(started)
        except AirflowSkipException:
            raise
        except Exception as error:
            record_failure("check_silver", started, error)
            raise

    def training_input(started):
        context = get_current_context()
        last, _ = read_json(LAST_EVALUATION)
        if last and context["data_interval_end"].day != 1 and not context["dag_run"].external_trigger:
            raise AirflowSkipException("Le prochain contrôle de Silver est prévu le premier du mois")
        snapshot = next(iter(query("silver_snapshot.sql"))).snapshot_at
        if snapshot is None:
            record("check_silver", "SKIPPED", started, decision="WAITING_FOR_SILVER_BACKUP")
            raise AirflowSkipException("Aucun chargement Silver sauvegardé avec de nouvelles observations")
        stamp = snapshot.astimezone(timezone.utc).isoformat()
        trial = hashlib.sha256(f"{stamp}:{CONFIG['revision']}".encode()).hexdigest()[:24]
        selection = {"snapshot_at": stamp, "trial_id": trial}
        if last and last["trial_id"] == trial:
            record("check_silver", "SKIPPED", started, selection, decision="SILVER_AND_CODE_UNCHANGED")
            raise AirflowSkipException("Les données Silver et le code correspondent au dernier contrôle")
        release, _ = read_json(ACTIVE)
        date = started.date().isoformat()
        root = f"{BUCKET}/ml_training/date={date}/run={trial}"
        # Ce fichier fixe les entrées et les chemins du candidat pour tous les essais du même lot.
        input_uri = f"{BUCKET}/ml_training/inputs/{trial}.json"
        previous, _ = read_json(input_uri)
        if previous is None:
            selection.update(date=date, root=root, report_uri=f"{root}/report.json",
                             active_predictor=release["predictor_uri"] if release else None)
            write_json(input_uri, selection, 0)
        else:
            selection = previous
        record("check_silver", "SUCCEEDED", started, selection, decision="TRAIN_CANDIDATE")
        return selection

    @task
    def train(selection):
        started = now()
        try:
            report = run_training(selection)
            record("spark_train", "SUCCEEDED", started, selection, report, uri=selection["report_uri"])
            return report
        except Exception as error:
            record_failure("spark_train", started, error, selection)
            raise

    @task
    def publish(selection, report):
        started = now()
        step, model_version = "register_model", None
        try:
            model_version = register_model(selection, report)
            record(step, "SUCCEEDED", started, selection, report, version=model_version, uri=report["artifact_uri"])
            step, started = "release_model", now()
            active, generation = read_json(ACTIVE)
            release = {"trial_id": selection["trial_id"], "model_version": model_version,
                       "predictor_uri": report["predictor_uri"], "snapshot_at": selection["snapshot_at"]}
            decision = "KEEP_ACTIVE" if active else "NO_APPROVED_MODEL"
            if report["approved"]:
                if active is None or active["trial_id"] != selection["trial_id"]:
                    write_json(ACTIVE, release, generation)
                decision = "PROMOTE_CANDIDATE"
            record(step, "SUCCEEDED", started, selection, report, version=model_version,
                   uri=ACTIVE if report["approved"] else selection["report_uri"], decision=decision)
            last, generation = read_json(LAST_EVALUATION)
            if last is None or last["trial_id"] != selection["trial_id"]:
                write_json(LAST_EVALUATION, {**release, "decision": decision}, generation)
        except Exception as error:
            record_failure(step, started, error, selection, report, model_version)
            raise

    selected = select_input()
    publish(selected, train(selected))


train_model = smartgrid_train_model()
