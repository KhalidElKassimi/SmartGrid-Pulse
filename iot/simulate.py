"""Cloud Run Job. Publie les mesures horaires du NDJSON avec reprise."""

import json
import logging
import math
import os
import time
from uuid import uuid4

from google.api_core.exceptions import NotFound
from google.cloud import pubsub_v1

from common import blob, digest, encode, now, read_json, record, work, write_first


PIPELINE = "iot_simulator"
LOG = logging.getLogger(__name__)


def publish_stream(run_id, stats):
    if read_json(os.environ["MODEL_MANIFEST_URI"]) is None:
        raise RuntimeError("Le modèle approuvé de l’étape 4 doit être disponible avant la simulation")
    delay = float(os.environ.get("IOT_INTERVAL_SECONDS", "5"))
    limit = int(os.environ.get("IOT_MAX_EVENTS", "0"))
    if not math.isfinite(delay) or delay < 0 or limit < 0:
        raise ValueError("La cadence et la limite doivent être positives ou nulles")
    source_uri = os.environ["IOT_SOURCE_URI"]
    source = blob(source_uri)
    source.reload(timeout=15)
    generation = int(source.generation)
    stream = digest(f"{source_uri}#{generation}")[:24]
    checkpoint_uri = work(f"iot_published/checkpoints/{stream}.json")
    checkpoint = blob(checkpoint_uri)
    try:
        checkpoint.reload(timeout=15)
        revision = int(checkpoint.generation)
        last_line = json.loads(checkpoint.download_as_text(if_generation_match=revision, timeout=15))["line"]
    except NotFound:
        revision, last_line = 0, 0
    stats.update(checkpoint_uri=checkpoint_uri, source_generation=generation, last_line=last_line)

    with pubsub_v1.PublisherClient() as publisher, source.open("rt", encoding="utf-8") as records:
        for index, line in enumerate(records, 1):
            if index <= last_line or not line.strip():
                continue
            if limit and stats["published"] >= limit:
                break
            payload = json.loads(line)
            event_id = payload["event_id"]
            date = payload["timestamp_utc"][:10]
            uri = work(f"iot_published/date={date}/stream={stream}/line={index}.json")
            confirmed = read_json(uri)
            if confirmed is None:
                message_id = publisher.publish(os.environ["IOT_TOPIC"], data=encode(payload).encode(),
                                               event_id=event_id, source="SIMULATED_IOT").result(timeout=45)
                confirmed = write_first(uri, {"line": index, "event_id": event_id, "message_id": message_id,
                                              "published_at": now().isoformat(), "source_uri": source_uri,
                                              "source_generation": generation})
                stats["published"] += 1
            checkpoint.upload_from_string(encode(confirmed), content_type="application/json",
                                          if_generation_match=revision, timeout=15)
            revision = int(checkpoint.generation)
            stats["last_line"] = index
            LOG.info("Exécution %s. Ligne %d confirmée par Pub/Sub.", run_id, index)
            if delay:
                time.sleep(delay)


def main():
    started = now()
    run_id = os.environ.get("CLOUD_RUN_EXECUTION", f"simulation-{uuid4().hex}")
    stats = {"published": 0, "source_uri": os.environ["IOT_SOURCE_URI"]}
    try:
        publish_stream(run_id, stats)
        record(PIPELINE, run_id, "publish", "SUCCEEDED", started, uri=stats.get("checkpoint_uri"),
               written=stats["published"], details=stats)
    except Exception as error:
        LOG.exception("Échec du simulateur")
        try:
            record(PIPELINE, run_id, "publish", "FAILED", started, uri=stats.get("checkpoint_uri"),
                   written=stats["published"], details=stats, error=error)
        except Exception:
            LOG.exception("Échec de l’écriture du monitoring")
        raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
