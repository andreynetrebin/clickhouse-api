from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from app.api.v1.wms import tsd_registration_events as tsd
from app.core.config import get_settings
from app.main import app

base = "/api/v1/wms/tsd/registration-events"


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(get_settings(), "api_key", "test")
    return TestClient(app)


def test_one_app(client):
    paths = client.get("/openapi.json").json()["paths"]
    assert {"/api/wms/pairs", "/api/{system}/locks", "/api/v1/logs",
            base + "/pairs/export", base + "/search"} <= paths.keys()
    assert client.get("/api/wms/pairs").status_code == 401
    for path in ["/wms_tsd", "/overview", "/locks", "/assets/js/wms.js"]:
        assert client.get(path).status_code == 404
    assert client.get("/").json()["docs"] == "/docs"
    legacy = {
        "/api/health",
        "/api/overview",
        "/api/v1/events",
        "/api/v1/logs",
        "/api/v1/logs/{source}/events",
        "/api/v1/logs/{source}/summary",
        "/api/v1/wms/tech-log/events",
        "/api/v1/wms/tsd/registration-events",
        "/api/v1/wms/tsd/registration-events/errors",
        "/api/v1/wms/tsd/registration-events/pairs",
        "/api/v1/wms/tsd/registration-events/pairs/by-row-id/{row_id}",
        "/api/v1/wms/tsd/registration-events/pairs/export",
        "/api/v1/wms/tsd/registration-events/pairs/{request_id}",
        "/api/v1/wms/tsd/registration-events/search",
        "/api/wms/axelot",
        "/api/wms/axelot/event",
        "/api/wms/axelot/filters",
        "/api/wms/errors",
        "/api/wms/errors/filters",
        "/api/wms/filters",
        "/api/wms/journal-demo",
        "/api/wms/journal-demo/event",
        "/api/wms/journal-demo/filters",
        "/api/wms/pairs",
        "/api/wms/pairs/{request_id}",
        "/api/wms/summary",
        "/api/{system}/locks",
        "/api/{system}/locks/event",
        "/api/{system}/locks/summary",
        "/health",
        "/health/ready",
    }
    assert legacy <= paths.keys()


@pytest.mark.parametrize("route,area", [("/search", "response"), ("/pairs/export", "both")])
def test_search(client, monkeypatch, route, area):
    query = Mock(return_value=SimpleNamespace(result_rows=[(0,)], column_names=["count"]))
    monkeypatch.setattr(tsd, "_query", query)
    r = client.get(base + route, headers={"X-API-Key": "test"},
                   params={"text": "needle", "search_in": area})
    assert r.status_code == 200
    sql, params = query.call_args.args
    assert "needle" not in sql and params["search_text"] == "needle"
    assert "positionCaseInsensitiveUTF8(response_body_json" in sql
    assert ("positionCaseInsensitiveUTF8(request_body_json" in sql) == (area == "both")
