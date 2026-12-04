"""A request through a plain FastAPI app works with the installed OpenTelemetry API.

FastAPI 0.142+ records telemetry on every request. A version of opentelemetry-api that its
code cannot call turns every request into a 500, as with 1.46.0 and FastAPI 0.165.1.
"""

from fastapi import FastAPI
from fastapi.testclient import TestClient


def test_a_request_succeeds_with_the_native_telemetry_of_fastapi():
    app = FastAPI()

    @app.get("/")
    def root():
        return {"ok": True}

    assert TestClient(app).get("/").status_code == 200
