"""Serveur HTTP du conteneur associé à une version dans Model Registry."""

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from google.cloud import storage

from price_predictor import TARGET, predict_price


def read_model():
    artifact = urlparse(os.environ["AIP_STORAGE_URI"])
    name = artifact.path.strip("/") + "/price_model.json"
    raw = storage.Client().bucket(artifact.netloc).blob(name).download_as_text()
    return json.loads(raw)


class Handler(BaseHTTPRequestHandler):
    model = None

    def send_json(self, status, value):
        body = json.dumps(value, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == os.getenv("AIP_HEALTH_ROUTE", "/health"):
            self.send_json(200, {"status": "ready"})
        else:
            self.send_json(404, {"error": "Unknown route"})

    def do_POST(self):
        if self.path != os.getenv("AIP_PREDICT_ROUTE", "/predict"):
            self.send_json(404, {"error": "Unknown route"})
            return
        try:
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            predictions = [{TARGET: predict_price(instance, self.model)} for instance in data["instances"]]
            self.send_json(200, {"predictions": predictions})
        except (KeyError, TypeError, ValueError) as error:
            self.send_json(400, {"error": str(error)})


if __name__ == "__main__":
    Handler.model = read_model()
    ThreadingHTTPServer(("0.0.0.0", int(os.getenv("AIP_HTTP_PORT", "8080"))), Handler).serve_forever()
