"""Accès GCS et BigQuery pour le flux IoT."""

import hashlib
import json
import os
from datetime import datetime, timezone
from functools import cache
from pathlib import Path
from urllib.parse import urlsplit

from google.api_core.exceptions import Conflict, NotFound, PreconditionFailed
from google.cloud import bigquery, storage


def now():
    return datetime.now(timezone.utc)


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


@cache
def storage_client():
    return storage.Client()


@cache
def bigquery_client():
    return bigquery.Client(project=os.environ["PROJECT_ID"], location=os.environ["REGION"])


def blob(uri):
    parsed = urlsplit(uri)
    if parsed.scheme != "gs" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("URI GCS invalide")
    return storage_client().bucket(parsed.netloc).blob(parsed.path.lstrip("/"))


def work(path):
    return f"gs://{os.environ['IOT_BUCKET']}/{path}"


def read_json(uri):
    try:
        return json.loads(blob(uri).download_as_text(timeout=15))
    except NotFound:
        return None


def write_first(uri, value):
    obj = blob(uri)
    try:
        obj.upload_from_string(encode(value), if_generation_match=0, content_type="application/json", timeout=15)
        return value
    except PreconditionFailed:
        return json.loads(obj.download_as_text(timeout=15))


@cache
def statement(name):
    return Path(__file__).with_name(name).read_text(encoding="utf-8")


def query(sql, parameters, *, key=None):
    client = bigquery_client()
    config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter(name, kind, value) for name, (kind, value) in parameters.items()
    ])
    if key is None:
        return client.query(sql, job_config=config).result(timeout=45)

    # Une nouvelle livraison retrouve le même job, même après une réponse perdue.
    for attempt in range(32):
        job_id = f"sg_iot_{digest(key)[:32]}_{attempt}"
        try:
            job = client.get_job(job_id)
        except NotFound:
            try:
                job = client.query(sql, job_id=job_id, job_config=config, job_retry=None)
            except Conflict:
                job = client.get_job(job_id)
        if not job.error_result:
            return job.result(timeout=45, job_retry=None)
    raise RuntimeError(f"Trop d’échecs BigQuery pour {key}")


def record(pipeline, run_id, step, status, started, *, event_id=None, uri=None, model=None, error=None,
           read=None, written=None, rejected=None, duplicates=None, snapshot=None, details=None):
    finished = now()
    table = os.environ["OPS_DATASET"] + ".pipeline_runs"
    query(f"""
        INSERT INTO `{table}` (
          pipeline_name, run_id, step, status, started_at, finished_at, duration_ms, event_id,
          gcs_uri, model_version, error_message, rows_read, rows_written, rows_rejected, duplicate_rows,
          backup_status, snapshot_at, metrics
        ) VALUES (
          @pipeline, @run_id, @step, @status, @started, @finished, @duration, @event_id, @uri,
          @model, @error, @read, @written, @rejected, @duplicates, @backup, @snapshot, PARSE_JSON(@details)
        )
        """, {
        "pipeline": ("STRING", pipeline), "run_id": ("STRING", run_id), "step": ("STRING", step),
        "status": ("STRING", status), "started": ("TIMESTAMP", started), "finished": ("TIMESTAMP", finished),
        "duration": ("INT64", round((finished - started).total_seconds() * 1000)),
        "event_id": ("STRING", event_id), "uri": ("STRING", uri), "model": ("STRING", model),
        "error": ("STRING", str(error)[:1500] if error else None), "details": ("STRING", encode(details or {})),
        "read": ("INT64", read), "written": ("INT64", written), "rejected": ("INT64", rejected),
        "duplicates": ("INT64", duplicates), "backup": ("STRING", status if step == "backup_silver" else None),
        "snapshot": ("TIMESTAMP", snapshot),
    })
