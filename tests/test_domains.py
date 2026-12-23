from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from app.core.config import get_settings
from app.main import app
from app.repositories import logs


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr(get_settings(), "api_key", "test")
    mock = Mock()
    monkeypatch.setattr(logs, "get_clickhouse_client", lambda: mock)
    mock.query.return_value = SimpleNamespace(column_names=[], result_rows=[])
    return mock


client = TestClient(app, headers={"X-API-Key": "test"})
period = dict(date_from="2026-12-10T09:00:00Z", date_to="2026-12-10T09:05:00Z")


def get(path, **params):
    return client.get("/api/v1/" + path, params={**period, **params})


@pytest.mark.parametrize("prefix,key", [
    ("tj/ut", "tj-ut"), ("tj/wms", "tj-wms"), ("jr/wms", "jr-wms"),
    ("tsd/errors", "errors"), ("tsd/pairs", "pairs"), ("axelot", "axelot"),
])
def test_domain(db, prefix, key):
    spec = logs.SOURCES[key]
    for suffix in ["events", "summary", "timeline", "search", "top", "filters"]:
        args = {"group_by": spec.dimensions.split()[0]} if suffix in ("filters", "top") else {}
        assert get(prefix + "/" + suffix, text="needle", **args).status_code == 200
        assert spec.table in db.query.call_args.args[0]
    assert get(prefix + "/search").status_code == 422


def test_trace(db):
    response = get("diagnostics/wms/trace", session_id=7, connection_id=3)
    assert set(response.json()["sources"]) == {"tj-wms", "jr-wms", "errors", "pairs"}
    assert db.query.call_count == 4
    assert get("diagnostics/wms/trace", session_id=1, date_to="2026-12-10T11:00:00Z").status_code == 422
    assert db.query.call_count == 4


def test_domains(db):
    assert get("tsd/pairs/search", text="needle", search_in="response").status_code == 200
    sql = db.query.call_args.args[0]
    assert "response_body_json" in sql and "request_body_json" not in sql
    assert get("performance/ut/top").status_code == 200
    assert "duration_sec * 1000) DESC" in db.query.call_args.args[0]
    assert get("performance/other/top").status_code == 422
    assert get("jr/wms/top", group_by="bad").status_code == 422
    assert client.get("/api/v1/metadata").status_code == 200
    assert TestClient(app).get("/api/v1/metadata").status_code == 401
