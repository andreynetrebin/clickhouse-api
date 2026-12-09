from datetime import datetime, timezone

import pytest
from fastapi import HTTPException

from app.api.v1.wms import tsd_registration_events as tsd


class DummySettings:
    api_key = "test-cursor-secret"
    clickhouse_password = ""
    clickhouse_query_timeout = 5


def test_cursor_round_trip(monkeypatch):
    monkeypatch.setattr(tsd, "get_settings", lambda: DummySettings())
    filters = {"date_from": None, "date_to": None, "method": "GetGeneralDatas"}
    timestamp = datetime(2026, 12, 9, 12, 30, tzinfo=timezone.utc)

    cursor = tsd._encode_cursor(timestamp, 12345, filters)

    decoded_ts, decoded_id = tsd._decode_cursor(cursor, filters)
    assert decoded_ts == timestamp
    assert decoded_id == 12345


def test_cursor_rejects_changed_filters(monkeypatch):
    monkeypatch.setattr(tsd, "get_settings", lambda: DummySettings())
    cursor = tsd._encode_cursor(datetime(2026, 12, 9, tzinfo=timezone.utc), 123, {"method": "A"})

    with pytest.raises(HTTPException) as exc:
        tsd._decode_cursor(cursor, {"method": "B"})
    assert exc.value.status_code == 400


def test_cursor_rejects_tampering(monkeypatch):
    monkeypatch.setattr(tsd, "get_settings", lambda: DummySettings())
    cursor = tsd._encode_cursor(datetime(2026, 12, 9, tzinfo=timezone.utc), 123, {})
    tampered = ("A" if cursor[0] != "A" else "B") + cursor[1:]

    with pytest.raises(HTTPException) as exc:
        tsd._decode_cursor(tampered, {})
    assert exc.value.status_code == 400


def test_period_validation():
    with pytest.raises(HTTPException) as exc:
        tsd._validate_period(
            datetime(2026, 12, 10, tzinfo=timezone.utc),
            datetime(2026, 12, 9, tzinfo=timezone.utc),
        )
    assert exc.value.status_code == 422


def test_api_routes_keep_legacy_events_and_add_registration_api():
    from app.main import app

    # Use the public OpenAPI schema instead of app.routes internals:
    # newer FastAPI versions may keep included routers as _IncludedRouter objects.
    paths = set(app.openapi()["paths"])
    assert "/api/v1/events" in paths
    assert "/api/v1/wms/tech-log/events" in paths
    assert "/api/v1/wms/tsd/registration-events" in paths
    assert "/api/v1/wms/tsd/registration-events/pairs/export" in paths
    assert "/api/v1/wms/tsd/registration-events/search" in paths
    assert "/health/ready" in paths


def test_cursor_preserves_microseconds_and_signed_int64(monkeypatch):
    monkeypatch.setattr(tsd, "get_settings", lambda: DummySettings())
    filters = {"method": "GetGeneralDatas"}
    timestamp = datetime(2026, 12, 9, 12, 30, 45, 123456, tzinfo=timezone.utc)

    cursor = tsd._encode_cursor(timestamp, -12345, filters)

    decoded_ts, decoded_id = tsd._decode_cursor(cursor, filters)
    assert decoded_ts == timestamp
    assert decoded_id == -12345
