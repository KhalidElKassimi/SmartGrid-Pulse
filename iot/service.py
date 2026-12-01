"""Abonnement push Pub/Sub. Un traitement Silver par événement IoT."""

import base64
import json
import logging
import os
from decimal import Decimal
from functools import lru_cache
from string import Template
from uuid import uuid4

import google.auth
from flask import Flask, request
from google.api_core.exceptions import PreconditionFailed
from google.auth.transport.requests import AuthorizedSession

from common import blob, digest, encode, now, query, read_json, record, statement, work, write_first
from price_predictor import predict_price
from quality import Rejection, check_quality, columns, identity, normalize, numeric, timestamp


app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 64 * 1024
LOG = logging.getLogger(__name__)
PIPELINE = "iot_process"


def observation_sql_columns():
    names = {name: field["type"] for name, field in columns().items() if name not in ("timestamp_utc", "country_code")}
    return {
        "observation_columns": ", ".join(names),
        "observation_values": ", ".join(f"incoming.{name}" for name in names),
        "observation_select": ",\n    ".join(
            f"CAST(JSON_VALUE(@payload, '$.{name}') AS {kind}) AS {name}" for name, kind in names.items()
        ),
    }


@lru_cache(maxsize=4)
def sql(name):
    return Template(statement(name)).substitute(
        staging_table=os.environ["IOT_STAGING_TABLE"], silver_table=os.environ["SILVER_TABLE"],
        reject_table=os.environ["OPS_DATASET"] + ".data_quality_rejects", **observation_sql_columns(),
    )


def body_parameters(event):
    return {
        "event_id": ("STRING", event["event_id"]), "country_code": ("STRING", event["country_code"]),
        "timestamp_utc": ("TIMESTAMP", timestamp(event["timestamp_utc"])), "source": ("STRING", event["source"]),
        "payload": ("STRING", encode(event)),
    }


def decode_message(envelope):
    try:
        text = base64.b64decode(envelope["message"]["data"], validate=True)
        payload = json.loads(text)
        if not isinstance(payload, dict):
            raise ValueError()
        encode(payload)  # Les constantes NaN et Infinity sont exclues du JSON transporté.
        return payload
    except (KeyError, TypeError, ValueError):
        raise Rejection("invalid_pubsub_payload", "data", "Le message doit contenir un objet JSON encodé en base64") from None


@lru_cache(maxsize=4)
def model_artifact(uri):
    model = read_json(uri)
    if model is None:
        raise RuntimeError("Le fichier du modèle approuvé est introuvable")
    return model


def score(event):
    approved = read_json(os.environ["MODEL_MANIFEST_URI"])
    if approved is None:
        raise RuntimeError("Le manifeste du modèle approuvé est introuvable")
    price = predict_price(event, model_artifact(approved["predictor_uri"]))
    return {"electricity_price_eur_mwh": numeric(price), "model_version": approved["model_version"],
            "predicted_at": now().isoformat()}


def backup_silver(uri, record_json):
    try:
        blob(uri).upload_from_string(record_json + "\n", if_generation_match=0,
                                     content_type="application/x-ndjson", timeout=15)
    except PreconditionFailed:
        pass


def trigger_gold(event, approved, backup_uri):
    base = os.environ.get("GOLD_AIRFLOW_URI")
    if not base:
        return "SKIPPED"
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    with AuthorizedSession(creds) as session:
        response = session.post(f"{base.rstrip('/')}/api/v1/dags/publish_gold/dagRuns", json={
            "dag_run_id": f"iot__{event['event_id']}",
            "conf": {"event_id": event["event_id"], "timestamp_utc": event["timestamp_utc"],
                     "country_code": event["country_code"], "model_version": approved["model_version"],
                     "silver_backup_uri": backup_uri},
        }, timeout=20)
    if response.status_code != 409:
        response.raise_for_status()
    return "SUCCEEDED"


def save_rejection(run_id, started, payload, event_id, rejection):
    try:
        measured = timestamp(payload.get("timestamp_utc"))
    except Rejection:
        measured = None
    country = payload.get("country_code")
    rejected_id = digest(encode([event_id, payload, rejection.rule]))
    date = (measured or started).date()
    uri = work(f"iot_rejected/date={date}/reject={rejected_id}.json")
    write_first(uri, {"rule_id": rejection.rule, "field": rejection.field, "reason": str(rejection), "payload": payload})
    query(sql("reject_event.sql"), {
        "reject_id": ("STRING", rejected_id), "run_id": ("STRING", run_id), "rule_id": ("STRING", rejection.rule),
        "reason": ("STRING", str(rejection)), "event_id": ("STRING", event_id),
        "country_code": ("STRING", country if isinstance(country, str) else None),
        "field_name": ("STRING", rejection.field), "uri": ("STRING", uri),
        "timestamp_utc": ("TIMESTAMP", measured), "payload": ("STRING", encode(payload)),
    }, key=f"reject:{rejected_id}")
    record(PIPELINE, run_id, "quality", "REJECTED", started, event_id=event_id, uri=uri, rejected=1, error=rejection)


def process_event(raw, event_id, run_id, started):
    signature = digest(encode(raw))
    state = work(f"iot_state/{event_id}")
    registered = write_first(state + "/identity.json", {"sha256": signature})
    if registered["sha256"] != signature:
        raise Rejection("event_payload_conflict", "event_id", "Identifiant déjà associé à un autre message")
    if read_json(state + "/done.json") is not None:
        record(PIPELINE, run_id, "deduplication", "SKIPPED", started, event_id=event_id, duplicates=1)
        return

    event = normalize(raw)
    date = timestamp(event["timestamp_utc"]).date()
    suffix = f"date={date}/event={event_id}"
    normalized_uri = work(f"iot_normalized/{suffix}/observation.json")
    write_first(normalized_uri, event)
    prepared_uri = work(f"iot_prepared/{suffix}/observation.json")
    prepared = read_json(prepared_uri)
    if prepared is None:
        check_quality(event)
        prepared = write_first(prepared_uri, {**event, "prepared_at": now().isoformat()})
    record(PIPELINE, run_id, "quality", "SUCCEEDED", started, event_id=event_id, uri=normalized_uri, read=1)

    started = now()
    params = body_parameters(prepared)
    query(sql("prepare_event.sql"), {**params, "schema_version": ("STRING", event["schema_version"]),
                                    "prepared_at": ("TIMESTAMP", timestamp(prepared["prepared_at"]))},
          key=f"prepared:{event_id}")
    record(PIPELINE, run_id, "stage_observation", "SUCCEEDED", started, event_id=event_id, uri=prepared_uri)

    started = now()
    prediction_uri = work(f"iot_predictions/{suffix}/prediction.json")
    prediction = read_json(prediction_uri)
    if prediction is None:
        prediction = write_first(prediction_uri, {"event_id": event_id, "timestamp_utc": event["timestamp_utc"],
                                                  **score(prepared)})
    version = prediction["model_version"]
    record(PIPELINE, run_id, "predict_price", "SUCCEEDED", started, event_id=event_id, uri=prediction_uri, model=version)

    started = now()
    key = f"silver:{event['country_code']}:{event['timestamp_utc']}"
    rows = list(query(sql("merge_iot_silver.sql"), {
        **params, "price": ("NUMERIC", Decimal(prediction["electricity_price_eur_mwh"])),
    }, key=key))
    if len(rows) != 1 or rows[0].event_id != event_id or rows[0].source != event["source"]:
        raise Rejection("silver_hour_conflict", "timestamp_utc", "Cette heure a déjà une observation associée à une autre source ou à un autre événement")
    record(PIPELINE, run_id, "merge_silver", "SUCCEEDED", started, event_id=event_id, model=version,
           details={"silver_event_confirmed": True})

    started = now()
    root = work(f"silver/iot/{suffix}")
    backup_uri = f"{root}/observation.ndjson"
    backup_silver(backup_uri, rows[0].observation)
    manifest_uri = f"{root}/manifest.json"
    manifest = write_first(manifest_uri, {"event_id": event_id, "row_count": 1, "backup_uri": backup_uri,
                                          "snapshot_at": now().isoformat(), "model_version": version})
    record(PIPELINE, run_id, "backup_silver", "SUCCEEDED", started, event_id=event_id, uri=manifest_uri, model=version,
           written=1, snapshot=timestamp(manifest["snapshot_at"]))

    started = now()
    status = trigger_gold(event, prediction, manifest_uri)
    record(PIPELINE, run_id, "trigger_gold", status, started, event_id=event_id, uri=manifest_uri, model=version)
    write_first(state + "/done.json", {"manifest_uri": manifest_uri, "gold_status": status})


@app.post("/")
def handle_pubsub():
    started, run_id, event_id, payload = now(), f"iot-{uuid4().hex}", None, {}
    envelope = request.get_json(silent=True)
    try:
        try:
            payload = decode_message(envelope)
            event_id = identity(payload)
            process_event(payload, event_id, run_id, started)
        except Rejection as rejection:
            if not payload and isinstance(envelope, dict):
                raw_message = envelope.get("message")
                if isinstance(raw_message, dict):
                    payload = {"message_id": raw_message.get("messageId"), "encoded_data": raw_message.get("data")}
            save_rejection(run_id, started, payload, event_id, rejection)
        return ("", 204)
    except Exception as error:
        LOG.exception("Échec du traitement de l’événement %s", event_id)
        try:
            record(PIPELINE, run_id, "process_event", "FAILED", started, event_id=event_id, error=error)
        except Exception:
            LOG.exception("Échec de l’écriture du monitoring")
        return ("Traitement à reprendre", 503)
