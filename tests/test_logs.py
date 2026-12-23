from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from app.repositories import logs
from app.main import app

client = TestClient(app)
period = dict(date_from="2026-12-10T03:00:00.123456+03:00", date_to="2026-12-10T01:00:00Z")


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr(logs.get_settings(), "api_key", "test")
    mock = Mock()
    monkeypatch.setattr(logs, "get_clickhouse_client", lambda: mock)
    mock.query.return_value = SimpleNamespace(column_names=["events"], result_rows=[(1,), (2,)])
    return mock


def get(path, **params):
    return client.get("/api/v1/logs/" + path, params={**period, **params}, headers={"X-API-Key": "test"})


@pytest.mark.parametrize("source", logs.SOURCES)
def test_sources(db, source):
    spec = logs.SOURCES[source]
    payload = "x' OR 1=1"
    r = get(source + "/events", where=[spec.dimensions.split()[0] + "=" + payload], limit=1)
    assert r.json() == {"data": [{"events": 1}], "has_more": True}
    sql = db.query.call_args.args[0]
    assert spec.table in sql and payload not in sql
    params = db.query.call_args.kwargs["parameters"]
    assert params["start"] == "2026-12-10 00:00:00.123456" and params["v0"] == payload
    assert db.query.call_args.kwargs["settings"]["readonly"] == 1
    assert get(source + "/summary", bucket="hour", group_by=spec.dimensions.split()[0]).status_code == 200
    assert "GROUP BY" in db.query.call_args.args[0]


def test_empty(db):
    db.query.return_value = SimpleNamespace(column_names=["measured", "percentiles_ms"],
                                           result_rows=[(0, [float("nan")] * 3)])
    assert get("pairs/summary").json()["data"][0]["percentiles_ms"] is None


def test_rejections(db):
    assert client.get("/api/v1/logs").status_code == 401
    for args in [dict(fields="sql"), dict(where="bad=x"), dict(min_ms=1), dict(sort="slowest"),
                 dict(date_to=period["date_from"]), dict(date_to="2026-12-12T00:00:00Z"),
                 dict(date_from="2026-12-10T00:00:00")]:
        assert get("errors/events", **args).status_code == 422
    assert get("pairs/summary", group_by="action;--").status_code == 422
    assert get("other/events").status_code == 404
    db.query.assert_not_called()


def test_db_failure(db):
    db.query.side_effect = RuntimeError("private")
    response = get("axelot/events")
    assert response.status_code == 502 and "private" not in response.text
