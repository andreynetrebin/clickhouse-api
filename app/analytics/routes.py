from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from app.core.security import require_legacy_key
from app.db.clickhouse import get_clickhouse_client

from . import axelot_logs, journal_demo_logs, journal_locks, tech_diagnostics



TABLE = "log_1c.tj_events_ut"
MOSCOW_TZ = timezone(timedelta(hours=3))
PERIODS = {
    "1h": timedelta(hours=1),
    "24h": timedelta(hours=24),
    "7d": timedelta(days=7),
    "30d": timedelta(days=30),
}


router = APIRouter(tags=["Compatibility"], dependencies=[Depends(require_legacy_key)])


def latest_complete_hour() -> datetime:
    now = datetime.now(MOSCOW_TZ)
    return now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)


def parse_local_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Некорректный формат даты. Используйте дату и время.") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=MOSCOW_TZ)
    else:
        parsed = parsed.astimezone(MOSCOW_TZ)
    return parsed


def as_utc_sql(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def metric(value, previous):
    value = float(value or 0)
    previous = float(previous or 0)
    delta = value - previous
    return {
        "value": value,
        "previous": previous,
        "delta": delta,
        "delta_pct": (delta / abs(previous) * 100) if previous else (None if value == 0 else None),
    }


router.include_router(tech_diagnostics.create_router(get_clickhouse_client, parse_local_datetime))


@router.get("/api/health")
def health(client = Depends(get_clickhouse_client)):
    try:
        client.ping()
        return {"status": "ok", "clickhouse": "connected"}
    except Exception:
        return {"status": "degraded", "clickhouse": "disconnected"}


@router.get("/api/overview")
def overview(
    period: str = Query(default="24h", pattern="^(1h|24h|7d|30d)$"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    client = Depends(get_clickhouse_client),
):

    if bool(date_from) != bool(date_to):
        raise HTTPException(status_code=422, detail="Для произвольного периода укажите начало и окончание.")

    max_end = latest_complete_hour()
    if date_from and date_to:
        start_local = parse_local_datetime(date_from)
        end_local = parse_local_datetime(date_to)
        if start_local >= end_local:
            raise HTTPException(status_code=422, detail="Начало периода должно быть раньше окончания.")
        if end_local > max_end:
            raise HTTPException(
                status_code=422,
                detail=f"Окончание периода не может быть позже {max_end.strftime('%d.%m.%Y %H:%M')} (UTC+3).",
            )
        duration = end_local - start_local
        if duration > timedelta(days=31):
            raise HTTPException(status_code=422, detail="Максимальная продолжительность произвольного периода — 31 день.")
    else:
        duration = PERIODS[period]
        end_local = max_end
        start_local = end_local - duration

    previous_start_local = start_local - duration
    start_utc = as_utc_sql(start_local)
    end_utc = as_utc_sql(end_local)
    previous_start_utc = as_utc_sql(previous_start_local)
    start_literal = f"toDateTime('{start_utc}', 'UTC')"
    end_literal = f"toDateTime('{end_utc}', 'UTC')"
    previous_start_literal = f"toDateTime('{previous_start_utc}', 'UTC')"

    try:
        metrics_result = client.query(
            f"""
            SELECT
                countIf(timestamp >= {start_literal} AND event_name = 'CALL') AS calls,
                sumIf(cpuTime_sec, timestamp >= {start_literal} AND event_name = 'CALL') AS cpu_sec,
                maxIf(memoryPeak, timestamp >= {start_literal} AND event_name = 'CALL') AS memory_peak,
                avgOrNullIf(memory, timestamp >= {start_literal} AND event_name = 'CALL') AS memory_avg,
                sumIf(inBytes, timestamp >= {start_literal} AND event_name = 'CALL') AS in_bytes,
                sumIf(outBytes, timestamp >= {start_literal} AND event_name = 'CALL') AS out_bytes,
                countIf(timestamp >= {start_literal} AND event_name = 'TLOCK' AND waitConnections != '') AS lock_waits,
                sumIf(duration_sec, timestamp >= {start_literal} AND event_name = 'TLOCK' AND waitConnections != '') AS lock_wait_sec,
                maxIf(timestamp, timestamp >= {start_literal}) AS last_event_at,

                countIf(timestamp < {start_literal} AND event_name = 'CALL') AS prev_calls,
                sumIf(cpuTime_sec, timestamp < {start_literal} AND event_name = 'CALL') AS prev_cpu_sec,
                maxIf(memoryPeak, timestamp < {start_literal} AND event_name = 'CALL') AS prev_memory_peak,
                avgOrNullIf(memory, timestamp < {start_literal} AND event_name = 'CALL') AS prev_memory_avg,
                sumIf(inBytes, timestamp < {start_literal} AND event_name = 'CALL') AS prev_in_bytes,
                sumIf(outBytes, timestamp < {start_literal} AND event_name = 'CALL') AS prev_out_bytes,
                countIf(timestamp < {start_literal} AND event_name = 'TLOCK' AND waitConnections != '') AS prev_lock_waits,
                sumIf(duration_sec, timestamp < {start_literal} AND event_name = 'TLOCK' AND waitConnections != '') AS prev_lock_wait_sec
            FROM {TABLE}
            WHERE timestamp >= {previous_start_literal}
              AND timestamp < {end_literal}
            """
        )
        row = metrics_result.result_rows[0]

        types_result = client.query(
            f"""
            SELECT event_name, count() AS events
            FROM {TABLE}
            WHERE timestamp >= {start_literal} AND timestamp < {end_literal}
            GROUP BY event_name
            ORDER BY events DESC
            LIMIT 10
            """
        )
        bucket = "toStartOfDay(timestamp)" if duration > timedelta(days=2) else "toStartOfHour(timestamp)"
        timeline_result = client.query(
            f"""
            SELECT {bucket} AS bucket, count() AS events
            FROM {TABLE}
            WHERE timestamp >= {start_literal} AND timestamp < {end_literal}
            GROUP BY bucket
            ORDER BY bucket
            """
        )

        metric_values = {
            "calls": metric(row[0], row[9]),
            "cpu_sec": metric(row[1], row[10]),
            "memory_peak": metric(row[2], row[11]),
            "memory_avg": metric(row[3], row[12]),
            "in_bytes": metric(row[4], row[13]),
            "out_bytes": metric(row[5], row[14]),
            "lock_waits": metric(row[6], row[15]),
            "lock_wait_sec": metric(row[7], row[16]),
        }
        last_event = row[8]
        return {
            "period": period if not (date_from and date_to) else "custom",
            "date_from": start_local.isoformat(),
            "date_to": end_local.isoformat(),
            "previous_date_from": previous_start_local.isoformat(),
            "previous_date_to": start_local.isoformat(),
            "max_date_to": max_end.isoformat(),
            "metrics": metric_values,
            "last_event_at": last_event.astimezone(timezone.utc).isoformat().replace("+00:00", "Z") if last_event else None,
            "events_by_type": [
                {"event_name": item[0] or "Не указан", "events": item[1]}
                for item in types_result.result_rows
            ],
            "events_timeline": [
                {"timestamp": item[0].astimezone(timezone.utc).isoformat().replace("+00:00", "Z"), "events": item[1]}
                for item in timeline_result.result_rows
            ],
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail="ClickHouse query failed") from exc



# WMS / ТСД data is published by the separate parsing_journal_events_wms pipeline.
WMS_PAIRS_TABLE = "log_1c.jr_events_wms_pairs"
WMS_ERRORS_TABLE = "log_1c.jr_events_wms_errors"


def _wms_datetime(value: str | None, field_name: str):
    if not value:
        return None
    parsed = parse_local_datetime(value)
    return parsed.astimezone(timezone.utc)


def _wms_filters(params: dict, method=None, device=None, action=None):
    clauses = []
    for field, values in (("method", method), ("device", device), ("action", action)):
        if values:
            keys = []
            for index, value in enumerate(values):
                key = f"{field}_{index}"
                params[key] = value
                keys.append("{" + key + ":String}")
            clauses.append(f"{field} IN ({', '.join(keys)})")
    return clauses


@router.get("/api/wms/filters")
def wms_filters(method: list[str] | None = Query(default=None), client = Depends(get_clickhouse_client)):
    try:
        methods = client.query(
            f"SELECT DISTINCT method FROM {WMS_PAIRS_TABLE} "
            "WHERE ifNull(method, '') != '' ORDER BY method"
        ).result_rows
        devices = client.query(
            f"SELECT DISTINCT device FROM {WMS_PAIRS_TABLE} "
            "WHERE ifNull(device, '') != '' ORDER BY device"
        ).result_rows
        method_params = {}
        method_clauses = _wms_filters(method_params, method=method)
        action_where = ("WHERE " + " AND ".join(method_clauses) + " AND ifNull(action, '') != ''"
                        if method_clauses else "WHERE ifNull(action, '') != ''")
        actions = client.query(
            f"SELECT DISTINCT action FROM {WMS_PAIRS_TABLE} {action_where} ORDER BY action",
            parameters=method_params,
        ).result_rows
        bounds = client.query(
            f"SELECT min(request_ts), max(request_ts) FROM {WMS_PAIRS_TABLE}"
        ).result_rows[0]
        return {
            "methods": [row[0] for row in methods if row[0]],
            "devices": [row[0] for row in devices if row[0]],
            "actions": [row[0] for row in actions if row[0]],
            "min_request_ts": bounds[0].isoformat(sep=" ") if bounds[0] else None,
            "max_request_ts": bounds[1].isoformat(sep=" ") if bounds[1] else None,
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail="ClickHouse query failed") from exc


def _wms_pair_clauses(params, method, device, action, date_from, date_to, pair_status, min_ms,
                      request_id, session_id, connection_id, body_search, search, overlap):
    clauses = _wms_filters(params, method, device, action)
    start_dt = _wms_datetime(date_from, "date_from")
    end_dt = _wms_datetime(date_to, "date_to")
    if start_dt and end_dt and end_dt <= start_dt:
        raise HTTPException(422, "Конец периода должен быть позже начала.")
    if start_dt:
        start_sql = "toDateTime64({date_from:String}, 6, 'UTC')"
        if overlap:
            clauses.append(f"(request_ts >= {start_sql} OR response_ts >= {start_sql})")
        else:
            clauses.append(f"request_ts >= {start_sql}")
        params["date_from"] = start_dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    if end_dt:
        end_sql = "toDateTime64({date_to:String}, 6, 'UTC')"
        time_field = "coalesce(request_ts, response_ts)" if overlap else "request_ts"
        clauses.append(f"{time_field} < {end_sql}")
        params["date_to"] = end_dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    for field, value in (("session_id", session_id), ("connection_id", connection_id)):
        if value:
            clauses.append(f"{field} = {{{field}:String}}")
            params[field] = value
    if pair_status:
        clauses.append("pair_status = {pair_status:String}")
        params["pair_status"] = pair_status
    if min_ms is not None:
        clauses.append("processing_ms >= {min_ms:Int32}")
        params["min_ms"] = min_ms
    if request_id is not None:
        clauses.append("request_id = {request_id:Int64}")
        params["request_id"] = request_id
    if body_search:
        clauses.append(
            "(positionCaseInsensitiveUTF8(ifNull(request_body_json, ''), {body_search:String}) > 0 "
            "OR positionCaseInsensitiveUTF8(ifNull(response_body_json, ''), {body_search:String}) > 0)"
        )
        params["body_search"] = body_search
    if search:
        clauses.append(
            "(positionCaseInsensitiveUTF8(toString(ifNull(request_id, 0)), {search:String}) > 0 "
            "OR positionCaseInsensitiveUTF8(ifNull(method, ''), {search:String}) > 0 "
            "OR positionCaseInsensitiveUTF8(ifNull(device, ''), {search:String}) > 0 "
            "OR positionCaseInsensitiveUTF8(ifNull(terminal, ''), {search:String}) > 0 "
            "OR positionCaseInsensitiveUTF8(ifNull(user_name, ''), {search:String}) > 0 "
            "OR positionCaseInsensitiveUTF8(ifNull(action, ''), {search:String}) > 0)"
        )
        params["search"] = search
    return clauses


@router.get("/api/wms/summary")
def wms_summary(
    date_from: str | None = None,
    date_to: str | None = None,
    method: list[str] | None = Query(default=None),
    device: list[str] | None = Query(default=None),
    action: list[str] | None = Query(default=None),
    pair_status: str | None = None,
    min_ms: int | None = Query(None, ge=0, le=2**31 - 1),
    request_id: int | None = Query(None, ge=-(2**63), le=2**63 - 1),
    body_search: str | None = Query(None, max_length=300),
    search: str = Query(""),
    session_id: str | None = Query(None, max_length=128),
    connection_id: str | None = Query(None, max_length=128),
    overlap: bool = False,
    client = Depends(get_clickhouse_client),
):
    params = {}
    clauses = _wms_pair_clauses(params, method, device, action, date_from, date_to, pair_status, min_ms,
                                request_id, session_id, connection_id, body_search, search, overlap)
    where_sql = "WHERE " + " AND ".join(clauses) if clauses else ""
    try:
        row = client.query(
            f"""
            SELECT
                count() AS total_pairs,
                countIf(pair_status = 'ok') AS ok_pairs,
                countIf(pair_status = 'no_response') AS no_response,
                countIf(pair_status = 'no_request') AS no_request,
                round(avgOrNullIf(processing_ms, pair_status = 'ok'), 1) AS avg_ms,
                quantileIf(0.95)(processing_ms, pair_status = 'ok') AS p95_ms,
                maxIf(processing_ms, pair_status = 'ok') AS max_ms,
                (SELECT max(request_ts) FROM {WMS_PAIRS_TABLE}) AS latest_data_ts
            FROM {WMS_PAIRS_TABLE}
            {where_sql}
            """,
            parameters=params,
        ).result_rows[0]
        return {
            "total_pairs": row[0] or 0,
            "ok_pairs": row[1] or 0,
            "no_response": row[2] or 0,
            "no_request": row[3] or 0,
            "avg_ms": row[4] or 0,
            "p95_ms": row[5] or 0,
            "max_ms": row[6] or 0,
            "latest_data_ts": row[7].isoformat(sep=" ") if row[7] else None,
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail="ClickHouse query failed") from exc


@router.get("/api/wms/pairs")
def wms_pairs(
    start: int = Query(0, ge=0),
    length: int = Query(50, ge=1, le=500),
    search: str = Query(""),
    date_from: str | None = None,
    date_to: str | None = None,
    method: list[str] | None = Query(default=None),
    device: list[str] | None = Query(default=None),
    action: list[str] | None = Query(default=None),
    pair_status: str | None = None,
    min_ms: int | None = Query(None, ge=0, le=2**31 - 1),
    request_id: int | None = Query(None, ge=-(2**63), le=2**63 - 1),
    body_search: str | None = Query(None, max_length=300),
    order_by: str = Query("request_ts", pattern="^(request_ts|response_ts|processing_ms|request_id|method|device|action|pair_status)$"),
    order_dir: str = Query("desc", pattern="^(asc|desc)$"),
    session_id: str | None = Query(None, max_length=128),
    connection_id: str | None = Query(None, max_length=128),
    overlap: bool = False,
    client = Depends(get_clickhouse_client),
):
    params = {"limit": length, "offset": start}
    clauses = _wms_pair_clauses(params, method, device, action, date_from, date_to, pair_status, min_ms,
                                request_id, session_id, connection_id, body_search, search, overlap)
    where_sql = "WHERE " + " AND ".join(clauses) if clauses else ""
    order_sql = f"{order_by} {order_dir.upper()}"
    try:
        total = client.query(
            f"SELECT count() FROM {WMS_PAIRS_TABLE} {where_sql}",
            parameters={k: v for k, v in params.items() if k not in ("limit", "offset")},
        ).result_rows[0][0]
        rows = client.query(
            f"""
            SELECT
                request_id, method, device, terminal, action,
                request_ts, response_ts, processing_ms, elapsed_ms,
                pair_status, user_name, session_id, connection_id, toString(row_id), toString(request_id)
            FROM {WMS_PAIRS_TABLE}
            {where_sql}
            ORDER BY {order_sql}, row_id
            LIMIT {{limit:UInt32}} OFFSET {{offset:UInt64}}
            """,
            parameters=params,
        ).result_rows
        columns = [
            "request_id", "method", "device", "terminal", "action",
            "request_ts", "response_ts", "processing_ms", "elapsed_ms",
            "pair_status", "user_name", "session_id", "connection_id", "row_id", "request_id_text",
        ]
        data = []
        for values in rows:
            item = dict(zip(columns, values))
            for key in ("request_ts", "response_ts"):
                if item[key] is not None:
                    item[key] = item[key].isoformat(sep=" ")
            data.append(item)
        return {"recordsTotal": total, "recordsFiltered": total, "data": data}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="ClickHouse query failed") from exc


@router.get("/api/wms/pairs/{request_id}")
def wms_pair_detail(
    request_id: int, row_id: UUID | None = None, client=Depends(get_clickhouse_client),
):
    parameters = {"request_id": request_id}
    condition = "request_id = {request_id:Int64}"
    if row_id is not None:
        parameters["row_id"] = str(row_id)
        condition = "row_id = {row_id:UUID} AND (request_id = {request_id:Int64} OR (isNull(request_id) AND {request_id:Int64} = 0))"
    try:
        rows = client.query(
            f"""
            SELECT request_id, request_body_json, response_body_json,
                   request_file, response_file, pair_status, request_ts, response_ts,
                   session_id, connection_id, method, action, device, toString(row_id)
            FROM {WMS_PAIRS_TABLE}
            WHERE {condition}
            ORDER BY request_ts DESC, row_id
            LIMIT 1
            """,
            parameters=parameters,
        ).result_rows
        if not rows:
            raise HTTPException(status_code=404, detail="Пара запрос–ответ не найдена")
        row = rows[0]
        return {
            "request_id": row[0],
            "request_body_json": row[1],
            "response_body_json": row[2],
            "request_file": row[3],
            "response_file": row[4],
            "pair_status": row[5],
            "request_ts": row[6].isoformat() if row[6] else None,
            "response_ts": row[7].isoformat() if row[7] else None,
            "session_id": row[8], "connection_id": row[9],
            "method": row[10], "action": row[11], "device": row[12], "row_id": row[13],
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail="ClickHouse query failed") from exc


def wms_demo_period(client, date_from, date_to, latest_timestamp, window):
    if bool(date_from) != bool(date_to):
        raise HTTPException(status_code=422, detail="Укажите начало и конец периода.")
    if date_from and date_to:
        start, end = parse_local_datetime(date_from), parse_local_datetime(date_to)
        if start >= end:
            raise HTTPException(status_code=422, detail="Конец периода должен быть позже начала.")
        return start, end
    try:
        latest = latest_timestamp(client) or datetime.now(MOSCOW_TZ)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось определить период журнала.") from exc
    end = latest.replace(second=0, microsecond=0) + timedelta(minutes=1)
    return end - window, end


@router.get("/api/wms/axelot/filters")
def wms_axelot_filters(client=Depends(get_clickhouse_client)):
    try:
        return axelot_logs.read_filters(client)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить фильтры Axelot.") from exc


@router.get("/api/wms/axelot")
def wms_axelot_events(
    date_from: str | None = None,
    date_to: str | None = None,
    level: str = Query("", max_length=50),
    event_type: str = Query("", max_length=80),
    search: str = Query("", max_length=300),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    order_by: Literal["timestamp", "level", "type", "operation", "message"] = "timestamp",
    order_dir: Literal["asc", "desc"] = "desc",
    client=Depends(get_clickhouse_client),
):
    start, end = wms_demo_period(client, date_from, date_to, axelot_logs.latest_timestamp, timedelta(days=1))
    try:
        data = axelot_logs.read_events(
            client, start, end, level, event_type, search.strip(), offset, limit, order_by, order_dir
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить журнал Axelot.") from exc
    return {**data, "date_from": start.isoformat(), "date_to": end.isoformat()}


@router.get("/api/wms/axelot/event")
def wms_axelot_event(
    log_date: date,
    source: str = Query(max_length=1024),
    event_id: str = Query(min_length=64, max_length=64),
    client=Depends(get_clickhouse_client),
):
    try:
        event = axelot_logs.read_event(client, log_date, source, event_id)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить детали Axelot.") from exc
    if event is None:
        raise HTTPException(status_code=404, detail="Событие отсутствует в журнале Axelot.")
    return event


@router.get("/api/wms/journal-demo/filters")
def wms_journal_demo_filters(client=Depends(get_clickhouse_client)):
    try:
        return journal_demo_logs.read_filters(client)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить фильтры журнала регистрации.") from exc


@router.get("/api/wms/journal-demo")
def wms_journal_demo_events(
    date_from: str | None = None,
    date_to: str | None = None,
    level: str = Query("", max_length=50),
    event_type: str = Query("", max_length=512),
    event_selection: str = Query("", max_length=6000),
    search: str = Query("", max_length=300),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    order_by: Literal["event_time", "severity", "event_name", "user_name", "comment"] = "event_time",
    order_dir: Literal["asc", "desc"] = "desc",
    client=Depends(get_clickhouse_client),
):
    start, end = wms_demo_period(client, date_from, date_to, journal_demo_logs.latest_timestamp, timedelta(hours=1))
    try:
        try:
            event_types = journal_demo_logs.selected_event_names(client, event_selection)
        except journal_demo_logs.StaleCatalog as exc:
            raise HTTPException(409, "Справочник событий обновился. Обновите страницу и повторите выбор.") from exc
        except ValueError as exc:
            raise HTTPException(422, "Некорректный выбор событий журнала.") from exc
        data = journal_demo_logs.read_events(
            client, start, end, level, event_type, search.strip(), offset, limit, order_by, order_dir,
            event_types=event_types,
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить журнал регистрации.") from exc
    return {**data, "date_from": start.isoformat(), "date_to": end.isoformat()}


@router.get("/api/wms/journal-demo/event")
def wms_journal_demo_event(
    log_date: date,
    source_id: str = Query(max_length=1024),
    event_epoch: int = Query(ge=0, le=2**32 - 1),
    source_file: str = Query(max_length=4096),
    attempt_id: UUID = Query(),
    source_row: int = Query(ge=0, le=2**64 - 1),
    client=Depends(get_clickhouse_client),
):
    try:
        event = journal_demo_logs.read_event(client, log_date, source_id, event_epoch, source_file, attempt_id, source_row)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить детали журнала регистрации.") from exc
    if event is None:
        raise HTTPException(status_code=404, detail="Событие отсутствует в журнале регистрации.")
    return event


@router.get("/api/wms/errors/filters")
def wms_error_filters(client=Depends(get_clickhouse_client)):
    try:
        methods, devices = client.query(f"""
            SELECT
                arraySort(groupUniqArrayIf(ifNull(method, ''), notEmpty(ifNull(method, '')))),
                arraySort(groupUniqArrayIf(ifNull(device, ''), notEmpty(ifNull(device, ''))))
            FROM {WMS_ERRORS_TABLE}
        """).result_rows[0]
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить фильтры ошибок ТСД.") from exc
    return {"methods": methods, "devices": devices}


@router.get("/api/wms/errors")
def wms_errors(
    date_from: str | None = None,
    date_to: str | None = None,
    method: list[str] | None = Query(default=None),
    device: list[str] | None = Query(default=None),
    search: str = Query("", max_length=300),
    start: int = Query(0, ge=0),
    length: int = Query(50, ge=1, le=100),
    order_by: Literal["event_ts", "method", "device", "comment_raw"] = "event_ts",
    order_dir: Literal["asc", "desc"] = "desc",
    client=Depends(get_clickhouse_client),
):
    start_dt = _wms_datetime(date_from, "date_from")
    end_dt = _wms_datetime(date_to, "date_to")
    if start_dt and end_dt and start_dt >= end_dt:
        raise HTTPException(status_code=422, detail="Конец периода должен быть позже начала.")

    params = {}
    clauses = _wms_filters(params, method=method, device=device)
    if start_dt:
        params["date_from"] = start_dt.strftime("%Y-%m-%d %H:%M:%S.%f")
        clauses.append("event_ts >= toDateTime64({date_from:String}, 6, 'UTC')")
    if end_dt:
        params["date_to"] = end_dt.strftime("%Y-%m-%d %H:%M:%S.%f")
        clauses.append("event_ts < toDateTime64({date_to:String}, 6, 'UTC')")
    if search.strip():
        params["search"] = search.strip()
        fields = ("comment_raw", "user_name", "terminal", "device", "method", "session_id", "connection_id")
        clauses.append("(" + " OR ".join(
            f"positionCaseInsensitiveUTF8(ifNull({field}, ''), {{search:String}}) > 0" for field in fields
        ) + ")")
    condition = "WHERE " + " AND ".join(clauses) if clauses else ""
    sort_fields = {
        "event_ts": "event_ts",
        "method": "nullIf(method, '')",
        "device": "coalesce(nullIf(device, ''), nullIf(terminal, ''))",
        "comment_raw": "nullIf(comment_raw, '')",
    }
    order = f"{sort_fields[order_by]} {order_dir.upper()} NULLS LAST"
    if order_by != "event_ts":
        order += ", event_ts DESC NULLS LAST"
    try:
        total = client.query(
            f"SELECT count() FROM {WMS_ERRORS_TABLE} {condition}", parameters=params
        ).result_rows[0][0]
        result = client.query(f"""
            SELECT toTimeZone(event_ts, 'UTC') AS event_utc, method, device, terminal,
                   user_name, session_id, connection_id, comment_raw, source_file
            FROM {WMS_ERRORS_TABLE}
            {condition}
            ORDER BY {order}, device, method, source_file, terminal,
                     user_name, session_id, connection_id, comment_raw
            LIMIT {{length:UInt32}} OFFSET {{start:UInt64}}
        """, parameters={**params, "length": length, "start": start})
        rows = list(result.named_results())
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось загрузить ошибки ТСД.") from exc
    for row in rows:
        timestamp = row.pop("event_utc")
        if timestamp is not None:
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            timestamp = timestamp.astimezone(MOSCOW_TZ).isoformat()
        row["event_ts"] = timestamp
    return {"total": total, "data": rows}


LockSystem = Literal["wms", "ut"]
LOCK_LABELS = {"wms": "WMS", "ut": "УТ"}


def lock_period(client, table, date_from, date_to):
    if bool(date_from) != bool(date_to):
        raise HTTPException(status_code=422, detail="Укажите начало и конец периода.")
    if date_from and date_to:
        start, end = parse_local_datetime(date_from), parse_local_datetime(date_to)
        if not timedelta(0) < end - start <= timedelta(days=31):
            raise HTTPException(status_code=422, detail="Конец периода должен быть позже начала. Максимальный период — 31 день.")
        return start, end
    try:
        latest = journal_locks.latest_event(client, table) or datetime.now(MOSCOW_TZ)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Не удалось определить период технологического журнала.") from exc
    end = latest.replace(second=0, microsecond=0) + timedelta(minutes=1)
    return end - timedelta(days=1), end


@router.get("/api/{system}/locks")
def lock_events(
    system: LockSystem,
    kind: Literal["waits", "timeouts", "deadlocks"] = "waits",
    date_from: str | None = None,
    date_to: str | None = None,
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    order_by: Literal["recorded_at", "started_at", "duration_sec", "waiter", "connections"] = "recorded_at",
    order_dir: Literal["asc", "desc"] = "desc",
    session: str = Query("", max_length=128),
    connection: int | None = Query(None, ge=1, le=2**32 - 1),
    min_sec: float | None = Query(None, ge=0, allow_inf_nan=False),
    client=Depends(get_clickhouse_client),
):
    table = journal_locks.TABLES[system]
    start, end = lock_period(client, table, date_from, date_to)
    try:
        result = journal_locks.read_events(
            client, table, kind, start, end, offset, limit, order_by, order_dir,
            session=session.strip(), connection=connection, min_sec=min_sec,
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Не удалось загрузить список событий ТЖ {LOCK_LABELS[system]}.") from exc
    return {**result, "date_from": start.isoformat(), "date_to": end.isoformat()}


@router.get("/api/{system}/locks/summary")
def lock_summary(
    system: LockSystem,
    date_from: str | None = None,
    date_to: str | None = None,
    client=Depends(get_clickhouse_client),
):
    table = journal_locks.TABLES[system]
    start, end = lock_period(client, table, date_from, date_to)
    previous_start = start - (end - start)
    try:
        current, previous, rankings = journal_locks.read_summary(client, table, previous_start, start, end)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Не удалось загрузить показатели ТЖ {LOCK_LABELS[system]}.") from exc
    return {
        "date_from": start.isoformat(),
        "date_to": end.isoformat(),
        "previous_date_from": previous_start.isoformat(),
        "previous_date_to": start.isoformat(),
        "rankings": rankings,
        "metrics": {
            key: metric(current.get(key), previous.get(key))
            for key in (*journal_locks.KINDS, "wait_sec")
        },
    }


@router.get("/api/{system}/locks/event")
def lock_event(
    system: LockSystem,
    event_us: int = Query(ge=0, le=253402289999999999),
    directory: str = Query(max_length=1024),
    source: str = Query(max_length=1024),
    line: int = Query(ge=0, le=2**64 - 1),
    blocker_id: int | None = Query(None, ge=1, le=2**32 - 1),
    client=Depends(get_clickhouse_client),
):
    table = journal_locks.TABLES[system]
    try:
        event = journal_locks.read_log_record(client, table, event_us, directory, source, line)
        if event is None:
            raise HTTPException(status_code=404, detail="Событие отсутствует в журнале.")
        if blocker_id is None:
            return journal_locks.read_event(client, table, event)
        blocker = journal_locks.read_blocker(client, table, event, blocker_id)
        if blocker is None:
            raise HTTPException(status_code=404, detail="Соединение отсутствует среди захватчиков этого ожидания.")
        return blocker
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Не удалось загрузить детали события ТЖ {LOCK_LABELS[system]}.") from exc
