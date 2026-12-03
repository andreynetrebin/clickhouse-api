from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import AwareDatetime

from app.core.config import get_settings
from app.core.security import require_api_key
from app.db.clickhouse import get_clickhouse_client

router = APIRouter(prefix="/events", tags=["Events"], dependencies=[Depends(require_api_key)])

TABLE = "log_1c.tj_events_wms"

# Explicit allowlist prevents SQL injection through the fields query parameter.
ALLOWED_FIELDS = {
    "timestamp", "directory_name", "source_file", "line_number", "loaded_at",
    "event_name", "level", "duration_sec", "p_processName", "t_computerName",
    "t_connectID", "usr", "dbpid", "osThread", "sessionID", "sessionID_main",
    "sessionID_extra", "trans", "func", "module", "method", "memory",
    "memoryPeak", "inBytes", "outBytes", "cpuTime_sec", "tableName", "context",
    "sql", "sdbl", "planSQLText", "exception", "locks", "waitConnections",
    "deadlockConnectionIntersections", "lkaid", "lka", "lkp", "lkpid", "lksrc",
    "rows", "rowsAffected", "description", "agentURL", "procURL", "pid",
    "processID", "txt", "data", "severity", "category",
}
DEFAULT_FIELDS = [
    "timestamp", "event_name", "duration_sec", "directory_name", "p_processName",
    "t_computerName", "t_connectID", "usr", "sessionID", "func", "module",
    "method", "cpuTime_sec", "memory", "memoryPeak", "inBytes", "outBytes",
    "tableName", "waitConnections", "locks", "description", "processID", "pid",
]


def _validate_fields(fields: str | None) -> list[str]:
    if not fields:
        return DEFAULT_FIELDS
    requested = list(dict.fromkeys(part.strip() for part in fields.split(",") if part.strip()))
    if not requested:
        raise HTTPException(status_code=422, detail="At least one field must be specified")
    invalid = sorted(set(requested) - ALLOWED_FIELDS)
    if invalid:
        raise HTTPException(status_code=422, detail={"message": "Unknown fields", "fields": invalid})
    if "timestamp" not in requested:
        requested.insert(0, "timestamp")
    return requested


@router.get("", summary="Получить события за период")
def get_events(
    date_from: AwareDatetime = Query(..., description="Начало периода включительно, ISO 8601 с часовым поясом"),
    date_to: AwareDatetime = Query(..., description="Конец периода исключительно, ISO 8601 с часовым поясом"),
    event_name: str | None = Query(default=None, description="Фильтр по имени события, например CALL или TLOCK"),
    directory_name: str | None = Query(default=None),
    t_connect_id: int | None = Query(default=None, ge=0, le=4294967295, alias="t_connectID"),
    fields: str | None = Query(default=None, description="Список возвращаемых колонок через запятую; по умолчанию базовый набор"),
    limit: int = Query(default=1000, ge=1),
    offset: int = Query(default=0, ge=0, le=1_000_000),
    include_total: bool = Query(default=False, description="Дополнительно выполнить COUNT по тому же фильтру"),
) -> dict[str, Any]:
    if date_to <= date_from:
        raise HTTPException(status_code=422, detail="date_to must be later than date_from")

    settings = get_settings()
    if limit > settings.api_max_limit:
        raise HTTPException(status_code=422, detail=f"limit cannot exceed {settings.api_max_limit}")

    selected_fields = _validate_fields(fields)
    where = [
        "timestamp >= {date_from:DateTime64(6, 'Europe/Moscow')}",
        "timestamp < {date_to:DateTime64(6, 'Europe/Moscow')}",
    ]
    parameters: dict[str, Any] = {"date_from": date_from, "date_to": date_to}
    if event_name:
        where.append("event_name = {event_name:String}")
        parameters["event_name"] = event_name
    if directory_name:
        where.append("directory_name = {directory_name:String}")
        parameters["directory_name"] = directory_name
    if t_connect_id is not None:
        where.append("t_connectID = {t_connect_id:UInt32}")
        parameters["t_connect_id"] = t_connect_id

    where_sql = " AND ".join(where)
    fields_sql = ", ".join(f"`{field}`" for field in selected_fields)
    query = (
        f"SELECT {fields_sql} FROM {TABLE} WHERE {where_sql} "
        "ORDER BY timestamp, line_number LIMIT {fetch_limit:UInt32} OFFSET {offset:UInt64}"
    )
    parameters.update({"fetch_limit": limit + 1, "offset": offset})

    try:
        client = get_clickhouse_client()
        result = client.query(
            query,
            parameters=parameters,
            settings={"max_execution_time": settings.clickhouse_query_timeout, "readonly": 1},
        )
        items = [dict(zip(result.column_names, row)) for row in result.result_rows[:limit]]
        has_more = len(result.result_rows) > limit
        total = None
        if include_total:
            count_result = client.query(
                f"SELECT count() FROM {TABLE} WHERE {where_sql}",
                parameters={k: v for k, v in parameters.items() if k not in {"limit", "offset"}},
                settings={"max_execution_time": settings.clickhouse_query_timeout, "readonly": 1},
            )
            total = count_result.result_rows[0][0]
    except Exception as exc:
        # Avoid returning connection details, SQL, or credentials to API clients.
        raise HTTPException(status_code=502, detail="ClickHouse query failed") from exc

    return {
        "data": items,
        "pagination": {
            "limit": limit,
            "offset": offset,
            "returned": len(items),
            "total": total,
            "has_more": has_more,
        },
        "filters": {
            "date_from": date_from.isoformat(),
            "date_to": date_to.isoformat(),
            "event_name": event_name,
            "directory_name": directory_name,
            "t_connectID": t_connect_id,
        },
    }
