from datetime import datetime, timezone

from fastapi.testclient import TestClient

from app.main import app
from app.api.v1 import events


def test_health():
    with TestClient(app) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_fields_allowlist():
    assert events._validate_fields("event_name,duration_sec") == ["timestamp", "event_name", "duration_sec"]


def test_fields_reject_unknown_column():
    from fastapi import HTTPException
    try:
        events._validate_fields("timestamp,evil_column")
    except HTTPException as exc:
        assert exc.status_code == 422
    else:
        raise AssertionError("Unknown field must be rejected")
