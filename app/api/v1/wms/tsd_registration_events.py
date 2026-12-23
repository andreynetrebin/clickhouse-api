import base64
import hashlib
import hmac
import json
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

import logging
from clickhouse_connect.driver.binding import DT64Param
from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import AwareDatetime

from app.core.config import get_settings
from app.core.security import require_api_key
from app.db.clickhouse import get_clickhouse_client

logger = logging.getLogger(__name__)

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
MAX_EXPORT_PAGE_SIZE = 5000


def _validate_period(date_from: AwareDatetime | None, date_to: AwareDatetime | None) -> None:
    if date_from and date_to and date_to <= date_from:
        raise HTTPException(status_code=422, detail="date_to must be later than date_from")


def _where(date_from, date_to, method=None, action=None, device=None, terminal=None,
           user_name=None, session_id=None, connection_id=None):
    clauses = []
    params: dict[str, Any] = {}
    if date_from is not None:
        clauses.append("request_ts >= {date_from:DateTime64(6)}")
        params["date_from"] = date_from
    if date_to is not None:
        clauses.append("request_ts < {date_to:DateTime64(6)}")
        params["date_to"] = date_to
    for name, value in (("method", method), ("action", action), ("device", device),
                        ("terminal", terminal), ("user_name", user_name),
                        ("session_id", session_id), ("connection_id", connection_id)):
        if value is not None:
            clauses.append(f"{name} = {{{name}:String}}")
            params[name] = value
    return (" AND ".join(clauses) if clauses else "1", params)


def _rows(result: Any) -> list[dict[str, Any]]:
    return [dict(zip(result.column_names, row)) for row in result.result_rows]


def _query(sql: str, params: dict[str, Any]) -> Any:
    settings = get_settings()
    # Preserve fractional seconds in DateTime64 parameters, including cursor boundaries.
    params = {k: DT64Param(v) if isinstance(v, datetime) else v for k, v in params.items()}
    try:
        return get_clickhouse_client().query(
            sql, parameters=params,
            settings={
                "max_execution_time": settings.clickhouse_query_timeout,
                "readonly": 1,
            },
        )
    except Exception as exc:
        logger.exception("ClickHouse query failed: %s", exc)
        raise HTTPException(
            status_code=502,
            detail="ClickHouse query failed",
        ) from exc


def _cursor_secret() -> bytes:
    settings = get_settings()
    secret = settings.api_key or settings.clickhouse_password
    if not secret:
        raise HTTPException(status_code=503, detail="Cursor signing secret is not configured")
    return secret.encode()


def _filter_hash(filters: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(filters, sort_keys=True, default=str).encode()).hexdigest()


def _encode_cursor(request_ts: Any, request_id: Any, row_id: Any, filters: dict[str, Any]) -> str:
    payload = {"ts": request_ts.isoformat() if hasattr(request_ts, "isoformat") else str(request_ts),
               "id": str(request_id), "row_id": str(row_id), "filters": _filter_hash(filters)}
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    signature = hmac.new(_cursor_secret(), raw, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(raw + b"." + signature).decode().rstrip("=")


def _decode_cursor(cursor: str, filters: dict[str, Any]) -> tuple[datetime, int, str]:
    try:
        token = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        raw, separator, signature = token[:-33], token[-33:-32], token[-32:]
        if separator != b".":
            raise ValueError("invalid cursor framing")
        expected = hmac.new(_cursor_secret(), raw, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected):
            raise ValueError("invalid signature")
        payload = json.loads(raw)
        if payload["filters"] != _filter_hash(filters):
            raise ValueError("filters changed")
        row_id = str(UUID(payload["row_id"]))
        return datetime.fromisoformat(payload["ts"]), int(payload["id"]), row_id
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid or incompatible cursor") from exc


def _filter_args(date_from, date_to, method, action, device, terminal, user_name, session_id, connection_id):
    return {"date_from": date_from, "date_to": date_to, "method": method, "action": action,
            "device": device, "terminal": terminal, "user_name": user_name,
            "session_id": session_id, "connection_id": connection_id}


@router.get("", summary="Общий список пар и ошибок журнала регистрации ТСД")
def list_registration_events(
    date_from: AwareDatetime | None = None, date_to: AwareDatetime | None = None,
    method: str | None = None, action: str | None = None, device: str | None = None,
    terminal: str | None = None, user_name: str | None = None,
    session_id: str | None = None, connection_id: str | None = None,
    page: int = Query(1, ge=1), page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
):
    _validate_period(date_from, date_to)
    pair_where, pair_params = _where(date_from, date_to, method, action, device, terminal,
                                     user_name, session_id, connection_id)
    error_where, error_params = _where(date_from, date_to, method, None, device, terminal,
                                       user_name, session_id, connection_id)
    error_where = error_where.replace("request_ts", "event_ts")
    union = f"""
        SELECT toString(request_id) AS event_id, toString(row_id) AS row_id,
               'pair' AS event_type, request_ts AS event_ts,
               method, action, device, terminal, user_name, session_id, connection_id,
               pair_status AS status, toNullable(toInt64(processing_ms)) AS processing_ms,
               toNullable(toInt64(elapsed_ms)) AS elapsed_ms,
               CAST(NULL, 'Nullable(String)') AS error_text
        FROM {PAIRS_TABLE} WHERE {pair_where}
        UNION ALL
        SELECT CAST(NULL, 'Nullable(String)') AS event_id,
               CAST(NULL, 'Nullable(String)') AS row_id, 'error' AS event_type, event_ts,
               method, CAST(NULL, 'Nullable(String)') AS action, device, terminal, user_name,
               session_id, connection_id, 'error' AS status,
               CAST(NULL, 'Nullable(Int64)') AS processing_ms,
               CAST(NULL, 'Nullable(Int64)') AS elapsed_ms, comment_raw AS error_text
        FROM {ERRORS_TABLE} WHERE {error_where}
    """
    params = {**pair_params, **error_params}
    total = int(_query(f"SELECT count() FROM ({union})", params).result_rows[0][0])
    offset = (page - 1) * page_size
    result = _query(
        f"SELECT * FROM ({union}) ORDER BY event_ts DESC, event_type ASC "
        "LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": offset},
    )
    return {"success": True, "data": _rows(result),
            "pagination": {"page": page, "page_size": page_size, "total": total,
                           "total_pages": (total + page_size - 1) // page_size}}


@router.get("/pairs", summary="Список пар запрос–ответ")
def list_pairs(
    date_from: AwareDatetime | None = None, date_to: AwareDatetime | None = None,
    method: str | None = None, action: str | None = None, device: str | None = None,
    terminal: str | None = None, user_name: str | None = None,
    session_id: str | None = None, connection_id: str | None = None,
    page: int = Query(1, ge=1), page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
):
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, action, device, terminal,
                           user_name, session_id, connection_id)
    total = int(_query(f"SELECT count() FROM {PAIRS_TABLE} WHERE {where}", params).result_rows[0][0])
    result = _query(
        f"SELECT row_id, request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file FROM {PAIRS_TABLE} WHERE {where} "
        "ORDER BY request_ts DESC, request_id DESC, row_id DESC LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": (page - 1) * page_size},
    )
    return {"success": True, "data": _rows(result),
            "pagination": {"page": page, "page_size": page_size, "total": total,
                           "total_pages": (total + page_size - 1) // page_size}}


SearchArea = Literal["request", "response", "both"]


def _body_condition(area: SearchArea) -> str:
    fields = {
        "request": ["request_body_json"],
        "response": ["response_body_json"],
        "both": ["request_body_json", "response_body_json"],
    }[area]
    return " AND (" + " OR ".join(
        f"positionCaseInsensitiveUTF8({column}, {{search_text:String}}) > 0" for column in fields
    ) + ")"


@router.get("/pairs/export", summary="Постраничная выгрузка пар с курсором")
def export_pairs(
    date_from: AwareDatetime | None = None, date_to: AwareDatetime | None = None,
    method: str | None = None, action: str | None = None, device: str | None = None,
    terminal: str | None = None, user_name: str | None = None,
    session_id: str | None = None, connection_id: str | None = None,
    page_size: int = Query(DEFAULT_EXPORT_PAGE_SIZE, ge=1, le=MAX_EXPORT_PAGE_SIZE),
    cursor: str | None = None,
    text: str | None = Query(None, min_length=2, max_length=500),
    search_in: SearchArea = "both",
):
    _validate_period(date_from, date_to)
    filters = _filter_args(date_from, date_to, method, action, device, terminal,
                           user_name, session_id, connection_id)
    where, params = _where(date_from, date_to, method, action, device, terminal,
                           user_name, session_id, connection_id)
    if text:
        where += _body_condition(search_in)
        params["search_text"] = text
        filters.update(text=text, search_in=search_in)
    if cursor:
        cursor_ts, cursor_id, cursor_row_id = _decode_cursor(cursor, filters)
        where += (" AND (request_ts < {cursor_ts:DateTime64(6)} OR "
                  "(request_ts = {cursor_ts:DateTime64(6)} AND request_id < {cursor_id:Int64}) OR "
                  "(request_ts = {cursor_ts:DateTime64(6)} AND request_id = {cursor_id:Int64} "
                  "AND row_id < {cursor_row_id:UUID}))")
        params.update({"cursor_ts": cursor_ts, "cursor_id": cursor_id,
                       "cursor_row_id": cursor_row_id})
    result = _query(
        f"SELECT row_id, request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file, request_body_json, response_body_json "
        f"FROM {PAIRS_TABLE} WHERE {where} "
        "ORDER BY request_ts DESC, request_id DESC, row_id DESC LIMIT {limit:UInt32}",
        {**params, "limit": page_size + 1},
    )
    items = _rows(result)
    has_more = len(items) > page_size
    items = items[:page_size]
    next_cursor = _encode_cursor(items[-1]["request_ts"], items[-1]["request_id"],
                                  items[-1]["row_id"], filters) if has_more else None
    return {"success": True, "data": items,
            "pagination": {"page_size": page_size, "returned": len(items),
                           "has_more": has_more, "next_cursor": next_cursor}}


@router.get("/errors", summary="Список ошибок журнала регистрации")
def list_errors(
    date_from: AwareDatetime | None = None, date_to: AwareDatetime | None = None,
    method: str | None = None, device: str | None = None, terminal: str | None = None,
    user_name: str | None = None, session_id: str | None = None, connection_id: str | None = None,
    page: int = Query(1, ge=1), page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
):
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, None, device, terminal,
                           user_name, session_id, connection_id)
    where = where.replace("request_ts", "event_ts")
    total = int(_query(f"SELECT count() FROM {ERRORS_TABLE} WHERE {where}", params).result_rows[0][0])
    result = _query(
        f"SELECT event_ts, method, device, terminal, user_name, session_id, connection_id, "
        f"comment_raw, source_file FROM {ERRORS_TABLE} WHERE {where} "
        "ORDER BY event_ts DESC LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": (page - 1) * page_size},
    )
    return {"success": True, "data": _rows(result),
            "pagination": {"page": page, "page_size": page_size, "total": total,
                           "total_pages": (total + page_size - 1) // page_size}}


@router.get("/search", summary="Поиск текста в запросе и ответе")
def search_request_body(
    text: str = Query(..., min_length=2, max_length=500),
    search_in: SearchArea = "request",
    date_from: AwareDatetime | None = None, date_to: AwareDatetime | None = None,
    method: str | None = None, action: str | None = None, device: str | None = None,
    terminal: str | None = None, user_name: str | None = None,
    session_id: str | None = None, connection_id: str | None = None,
    page: int = Query(1, ge=1), page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
):
    _validate_period(date_from, date_to)
    where, params = _where(date_from, date_to, method, action, device, terminal,
                           user_name, session_id, connection_id)
    where += _body_condition(search_in)
    params["search_text"] = text
    total = int(_query(f"SELECT count() FROM {PAIRS_TABLE} WHERE {where}", params).result_rows[0][0])
    result = _query(
        f"SELECT row_id, request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file FROM {PAIRS_TABLE} WHERE {where} "
        "ORDER BY request_ts DESC, request_id DESC, row_id DESC LIMIT {limit:UInt32} OFFSET {offset:UInt64}",
        {**params, "limit": page_size, "offset": (page - 1) * page_size},
    )
    return {"success": True, "data": _rows(result),
            "pagination": {"page": page, "page_size": page_size, "total": total,
                           "total_pages": (total + page_size - 1) // page_size},
            "search": {"text": text, "field": "both" if search_in == "both" else f"{search_in}_body_json", "case_sensitive": False}}


@router.get("/pairs/by-row-id/{row_id}", summary="Получение пары по уникальному row_id")
def get_pair_by_row_id(row_id: str):
    try:
        normalized_row_id = str(UUID(row_id))
    except (ValueError, TypeError, AttributeError) as exc:
        raise HTTPException(status_code=422, detail="row_id must be a valid UUID") from exc

    result = _query(
        f"SELECT row_id, request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file, request_body_json, response_body_json "
        f"FROM {PAIRS_TABLE} WHERE row_id = {{row_id:UUID}} LIMIT 1",
        {"row_id": normalized_row_id},
    )
    items = _rows(result)
    if not items:
        raise HTTPException(status_code=404, detail="Registration pair not found")
    return {"success": True, "data": items[0]}


@router.get("/pairs/{request_id}", summary="Детали пары запроса и ответа")
def get_pair(request_id: int = Path(..., ge=-9223372036854775808, le=9223372036854775807)):
    result = _query(
        f"SELECT row_id, request_id, method, action, device, terminal, request_ts, response_ts, "
        f"processing_ms, elapsed_ms, pair_status, user_name, session_id, connection_id, "
        f"request_file, response_file, request_body_json, response_body_json "
        f"FROM {PAIRS_TABLE} WHERE request_id = {{request_id:Int64}} "
        "ORDER BY row_id DESC LIMIT 1",
        {"request_id": request_id},
    )
    items = _rows(result)
    if not items:
        raise HTTPException(status_code=404, detail="Registration pair not found")
    return {"success": True, "data": items[0]}
