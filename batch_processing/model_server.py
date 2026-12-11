"""Serve the latest ETA correction model"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


MODEL_PATH = Path("data/models/arrival-eta-error-current/model.joblib")

class ModelHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/model": # GET http://model-server:8080/model -> to fetch the model
            self.send_error(404)
            return

        try:
            model = MODEL_PATH.read_bytes()
        except FileNotFoundError:
            self.send_error(503, "Model not found")
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(model)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(model)


if __name__ == "__main__":
    with ThreadingHTTPServer(("0.0.0.0", 8080), ModelHandler) as server:
        server.serve_forever()
