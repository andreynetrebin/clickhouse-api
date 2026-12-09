import base64
import hashlib
import hmac
import json
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import AwareDatetime

from app.core.config import get_settings
from app.core.security import require_api_key
from app.db.clickhouse import get_clickhouse_client

router = APIRouter(
    prefix="/wms/tsd/registration-events",
    tags=["WMS — TSD registration journal"],
    dependencies=[Depends(require_api_key)],
)

PAIRS_TABLE = "log_1c.jr_events_wms_pairs"
ERRORS_TABLE = "log_1c.jr_events_wms_errors"
DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 1000
DEFAULT_EXPORT_PAGE_SIZE = 5000
MAX_EXPORT_PAGE_SIZE = 10000


def _validate_period(date_from: AwareDatetime | None, date_to: AwareDatetime | None) -> None:
    if date_from and date_to and date_to <= date_from:
        raise HTTPException(status_code=422, detail="date_to must be later than date_from")


def _where(
    date_from: AwareDatetime | None,
    date_to: AwareDatetime | None,
    method: str | None = None,
    action: str | None = None,
    device: str | None = None,
    terminal: str | None = None,
    user_name: str | None = None,
    session_id: str | None = None,
    connection_id: str | None = None,
) -> tuple[str, dict[str, Any]]:
    clauses: list[str] = []
    params: dict[str, Any] = {}
    if date_from is not None:
        clauses.append("request_ts >= {date_from:DateTime64(3)}")
        params["date_from"] = date_from
    if date_to is not None:
        clauses.append("request_ts < {date_to:DateTime64(3)}")
        params["date_to"] = date_to
    for name, value in (
        ("method", method),
        ("action", action),
        ("device", device),
        ("terminal", terminal),
        ("user_name", user_name),
        ("session_id", session_id),
        ("connection_id", connection_id),
    ):
        if value is not None:
            clauses.append(f"{name} = {{{name}:String}}")
            params[name] = value
    return (" AND ".join(clauses) if clauses else "1", params)


def _rows(result: Any) -> list[dict[str, Any]]:
    return [dict(zip(result.column_names, row)) for row in result.result_rows]


def _query(sql: str, params: dict[str, Any]) -> Any:
    settings = get_settings()
    try:
        return get_clickhouse_client().query(
            sql,
            parameters=params,
            settings={"max_execution_time": settings.clickhouse_query_timeout, "readonly": 1},
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail="ClickHouse query failed") from exc


def _cursor_secret() -> bytes:
    settings = get_settings()
    secret = settings.api_key or settings.clickhouse_password
    if not secret:
        raise HTTPException(status_code=503, detail="Cursor signing secret is not configured")
    return secret.encode("utf-8")


def _encode_cursor(request_ts: Any, request_id: Any, filters: dict[str, Any]) -> str:
    payload = {
        "ts": request_ts.isoformat() if hasattr(request_ts, "isoformat") else str(request_ts),
        "id": str(request_id),
        "filters": hashlib.sha256(json.dumps(filters, sort_keys=True, default=str).encode()).hexdigest(),
    }
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    signature = hmac.new(_cursor_secret(), raw, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(raw + b"." + signature).decode().rstrip("=")


def _decode_cursor(cursor: str, filters: dict[str, Any]) -> tuple[datetime, int]:
    try:
        token = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        raw, signature = token.rsplit(b".", 1)
        expected = hmac.new(_cursor_secret(), raw, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected):
            raise ValueError("bad signature")
        payload = json.loads(raw)
        expected_filter_hash = hashlib.sha256(
            json.dumps(filters, sort_keys=True, default=str).encode()
        ).hexdigest()
        if payload["filters"] != expected_filter_hash:
            raise ValueError("filters changed")
        return datetime.fromisoformat(payload["ts"]), int(payload["id"])
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid or incompatible cursor") from exc


def _filter_args(
    date_from: AwareDatetime | None,
    date_to: AwareDatetime | None,
    method: str | None,
    action: str | None,
    device: str | None,
    terminal: str | None,
    user_name: str | None,
    session_id: str | None,
    connection_id: str | None,
) -> dict[str, Any]:
    return {
        "date_from": date_from, "date_to": date_to, "method": method,
        "action": action, "device": device, "terminal": terminal,
        "user_name": user_name, "session_id": session_id, "connection_id": connection_id,
    }


@router.get("", summary="Общий список пар и ошибок журнала регистрации ТСД")
def list_registration_events(
    date_from: AwareDatetime | None = None,
    date_to: AwareDatetime | None = None,
    method: str | None = None,
    action: str | None = None,
    device: str | None = None,
    terminal: str | None = None,
    user_name: str | None = None,
    session_id: str | None = None,
    connection_id: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
) -> dict[str, Any]:
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, action, device, terminal, user_name, session_id, connection_id)
    pair_where = where.replace("request_ts", "request_ts")
    error_where = where.replace("request_ts", "event_ts")
    error_where = error_where.replace(" AND action = {action:String}", "")
    if action is not None:
        # Errors do not have an action column.
        error_params = {k: v for k, v in params.items() if k != "action"}
    else:
        error_params = params
    union = f"""
        SELECT
            toString(request_id) AS event_id, 'pair' AS event_type, request_ts AS event_ts,
            method, action, device, terminal, user_name, session_id, connection_id,
            pair_status AS status, processing_ms, elapsed_ms,
            request_body_json AS request_body, response_body_json AS response_body,
            CAST(NULL, 'Nullable(String)') AS error_text
        FROM {PAIRS_TABLE} WHERE {pair_where}
        UNION ALL
        SELECT
            CAST(NULL, 'Nullable(String)') AS event_id, 'error' AS event_type, event_ts,
            method, CAST(NULL, 'Nullable(String)') AS action, device, terminal, user_name,
            session_id, connection_id, 'error' AS status,
            CAST(NULL, 'Nullable(Int64)') AS processing_ms,
            CAST(NULL, 'Nullable(Int64)') AS elapsed_ms,
            CAST(NULL, 'Nullable(String)') AS request_body,
            CAST(NULL, 'Nullable(String)') AS response_body,
            comment_raw AS error_text
        FROM {ERRORS_TABLE} WHERE {error_where}
    """
    count_result = _query(f"SELECT count() FROM ({union})", {**params, **error_params})
    total = int(count_result.result_rows[0][0])
    offset = (page - 1) * page_size
    rows = _query(
        f"SELECT * FROM ({union}) ORDER BY event_ts DESC, event_type ASC LIMIT {{limit:UInt32}} OFFSET {{offset:UInt64}}",
        {**params, **error_params, "limit": page_size, "offset": offset},
    )
    return {
        "success": True, "data": _rows(rows),
        "pagination": {"page": page, "page_size": page_size, "total": total,
                       "total_pages": (total + page_size - 1) // page_size},
    }


@router.get("/pairs", summary="Список пар запрос–ответ")
def list_pairs(
    date_from: AwareDatetime | None = None,
    date_to: AwareDatetime | None = None,
    method: str | None = None,
    action: str | None = None,
    device: str | None = None,
    terminal: str | None = None,
    user_name: str | None = None,
    session_id: str | None = None,
    connection_id: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
) -> dict[str, Any]:
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, action, device, terminal, user_name, session_id, connection_id)
    total = int(_query(f"SELECT count() FROM {PAIRS_TABLE} WHERE {where}", params).result_rows[0][0])
    offset = (page - 1) * page_size
    result = _query(
        f"SELECT request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file FROM {PAIRS_TABLE} WHERE {where} "
        "ORDER BY request_ts DESC, request_id DESC LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": offset},
    )
    return {
        "success": True, "data": _rows(result),
        "pagination": {"page": page, "page_size": page_size, "total": total,
                       "total_pages": (total + page_size - 1) // page_size},
    }


@router.get("/pairs/export", summary="Постраничная выгрузка пар с курсором")
def export_pairs(
    date_from: AwareDatetime | None = None,
    date_to: AwareDatetime | None = None,
    method: str | None = None,
    action: str | None = None,
    device: str | None = None,
    terminal: str | None = None,
    user_name: str | None = None,
    session_id: str | None = None,
    connection_id: str | None = None,
    page_size: int = Query(DEFAULT_EXPORT_PAGE_SIZE, ge=1, le=MAX_EXPORT_PAGE_SIZE),
    cursor: str | None = None,
) -> dict[str, Any]:
    _validate_period(date_from, date_to)
    filters = _filter_args(date_from, date_to, method, action, device, terminal, user_name, session_id, connection_id)
    where, params = _where(date_from, date_to, method, action, device, terminal, user_name, session_id, connection_id)
    if cursor:
        cursor_ts, cursor_id = _decode_cursor(cursor, filters)
        where += " AND (request_ts < {cursor_ts:DateTime64(3)} OR (request_ts = {cursor_ts:DateTime64(3)} AND request_id < {cursor_id:UInt64}))"
        params.update({"cursor_ts": cursor_ts, "cursor_id": cursor_id})
    result = _query(
        f"SELECT request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file, request_body_json, response_body_json "
        f"FROM {PAIRS_TABLE} WHERE {where} "
        "ORDER BY request_ts DESC, request_id DESC LIMIT {limit:UInt32}",
        {**params, "limit": page_size + 1},
    )
    items = _rows(result)
    has_more = len(items) > page_size
    items = items[:page_size]
    next_cursor = None
    if has_more and items:
        last = items[-1]
        next_cursor = _encode_cursor(last["request_ts"], last["request_id"], filters)
    return {
        "success": True, "data": items,
        "pagination": {"page_size": page_size, "returned": len(items),
                       "has_more": has_more, "next_cursor": next_cursor},
    }


@router.get("/errors", summary="Список ошибок журнала регистрации")
def list_errors(
    date_from: AwareDatetime | None = None,
    date_to: AwareDatetime | None = None,
    method: str | None = None,
    device: str | None = None,
    terminal: str | None = None,
    user_name: str | None = None,
    session_id: str | None = None,
    connection_id: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
) -> dict[str, Any]:
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, None, device, terminal, user_name, session_id, connection_id)
    where = where.replace("request_ts", "event_ts")
    total = int(_query(f"SELECT count() FROM {ERRORS_TABLE} WHERE {where}", params).result_rows[0][0])
    result = _query(
        f"SELECT event_ts, method, device, terminal, user_name, session_id, connection_id, "
        f"comment_raw, source_file FROM {ERRORS_TABLE} WHERE {where} "
        "ORDER BY event_ts DESC LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": (page - 1) * page_size},
    )
    return {
        "success": True, "data": _rows(result),
        "pagination": {"page": page, "page_size": page_size, "total": total,
                       "total_pages": (total + page_size - 1) // page_size},
    }


@router.get("/search", summary="Поиск текста внутри тела запроса")
def search_request_body(
    text: str = Query(..., min_length=2, max_length=500),
    date_from: AwareDatetime | None = None,
    date_to: AwareDatetime | None = None,
    method: str | None = None,
    action: str | None = None,
    device: str | None = None,
    terminal: str | None = None,
    user_name: str | None = None,
    session_id: str | None = None,
    connection_id: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
) -> dict[str, Any]:
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, action, device, terminal, user_name, session_id, connection_id)
    where += " AND positionCaseInsensitiveUTF8(request_body_json, {search_text:String}) > 0"
    params["search_text"] = text
    total = int(_query(f"SELECT count() FROM {PAIRS_TABLE} WHERE {where}", params).result_rows[0][0])
    result = _query(
        f"SELECT request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file FROM {PAIRS_TABLE} WHERE {where} "
        "ORDER BY request_ts DESC, request_id DESC LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": (page - 1) * page_size},
    )
    return {
        "success": True, "data": _rows(result),
        "pagination": {"page": page, "page_size": page_size, "total": total,
                       "total_pages": (total + page_size - 1) // page_size},
        "search": {"text": text, "field": "request_body_json", "case_sensitive": False},
    }


@router.get("/pairs/{request_id}", summary="Детали пары запроса и ответа")
def get_pair(request_id: int) -> dict[str, Any]:
    result = _query(
        f"SELECT request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file, request_body_json, response_body_json "
        f"FROM {PAIRS_TABLE} WHERE request_id = {{request_id:UInt64}} LIMIT 1",
        {"request_id": request_id},
    )
    items = _rows(result)
    if not items:
        raise HTTPException(status_code=404, detail="Registration pair not found")
    return {"success": True, "data": items[0]}
