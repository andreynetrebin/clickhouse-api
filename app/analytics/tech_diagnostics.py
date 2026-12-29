"""Read-only dashboard views of the WMS and UT technological journals."""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from . import journal_locks, tech_insights

System = Literal["wms", "ut"]
SortField = Literal["timestamp", "event_name", "duration_sec", "session", "connection", "user", "operation", "wait_sec"]
SORT_FIELDS = {
    "timestamp": "timestamp",
    "event_name": "event_name",
    "duration_sec": "duration_sec",
    "session": "nullIf(sessionID, '')",
    "connection": "t_connectID",
    "user": "nullIf(usr, '')",
    "operation": "nullIf(operation_name, '')",
    "wait_sec": "wait_sec",
}
KEY_ORDER = "directory_name, source_file, line_number, event_name"
OPERATION = tech_insights.OPERATION
EVENT_COLUMNS = f"""
    toUnixTimestamp64Micro(timestamp) AS event_us, event_name, duration_sec,
    directory_name, source_file, line_number, sessionID, t_connectID, usr,
    {OPERATION} AS operation_name,
    if(event_name = 'TLOCK' AND {journal_locks.WAIT_CONDITION} AND duration_sec > 0,
       duration_sec, NULL) AS wait_sec
"""


def period(client, table, date_from, date_to, parse_date, default_hours=1):
    if (date_from is None) != (date_to is None):
        raise HTTPException(422, "Укажите начало и конец периода.")
    if date_from is None:
        latest = journal_locks.latest_event(client, table) or datetime.now(journal_locks.MOSCOW)
        end = latest.replace(second=0, microsecond=0) + timedelta(minutes=1)
        return end - timedelta(hours=default_hours), end
    start, end = parse_date(date_from), parse_date(date_to)
    if not timedelta(0) < end - start <= timedelta(days=14):
        raise HTTPException(422, "Укажите период больше нуля и не более 14 дней.")
    return start, end


def filters(start, end, event_name, session, connection, user, search, min_sec, measured):
    clauses = [
        "timestamp >= fromUnixTimestamp64Micro({start:Int64}, 'Europe/Moscow')",
        "timestamp < fromUnixTimestamp64Micro({end:Int64}, 'Europe/Moscow')",
    ]
    params = {"start": journal_locks.epoch_us(start), "end": journal_locks.epoch_us(end)}
    for column, value in (("event_name", event_name), ("sessionID", session), ("usr", user)):
        if value:
            clauses.append(f"{column} = {{{column}:String}}")
            params[column] = value
    if connection is not None:
        clauses.append("t_connectID = {connection:UInt32}")
        params["connection"] = connection
    if search:
        columns = ("context", "sql", "sdbl", "exception", "description", "module", "method", "func")
        clauses.append("(" + " OR ".join(
            f"positionCaseInsensitiveUTF8({column}, {{search:String}}) > 0" for column in columns
        ) + ")")
        params["search"] = search
    if measured:
        clauses.append("duration_sec > 0")
    if min_sec is not None:
        clauses.append("duration_sec >= {min_sec:Float64}")
        params["min_sec"] = min_sec
    return " AND ".join(clauses), params


def event_json(row):
    return {
        **row,
        "timestamp": journal_locks.journal_time(row["event_us"]).isoformat(timespec="microseconds"),
        "event_us": str(row["event_us"]),
        "line_number": str(row["line_number"]),
    }


def create_router(client_dependency, parse_date):
    router = APIRouter(prefix="/api/diagnostics", tags=["Dashboard diagnostics"])

    @router.get("/{system}/events")
    def events(
        system: System, date_from: str | None = None, date_to: str | None = None,
        event_name: str = Query("", max_length=80), session: str = Query("", max_length=128),
        connection: int | None = Query(None, ge=0, le=2**32 - 1),
        user: str = Query("", max_length=256), search: str = Query("", max_length=300),
        family: Literal["all", "signals", "calls", "database", "locks", "errors", "admin"] = "all",
        operation: str = Query("", max_length=512), worker: str = Query("", max_length=256),
        error_category: str = Query("", max_length=256),
        min_sec: float | None = Query(None, ge=0, allow_inf_nan=False), measured: bool = False,
        order_by: SortField = "timestamp", order_dir: Literal["asc", "desc"] = "desc",
        offset: int = Query(0, ge=0, le=2**32 - 1), limit: int = Query(50, ge=1, le=100),
        client=Depends(client_dependency),
    ):
        table = journal_locks.TABLES[system]
        try:
            start, end = period(client, table, date_from, date_to, parse_date)
            where, params = filters(start, end, event_name.strip().upper(), session.strip(),
                                    connection, user.strip(), search.strip(), min_sec, measured)
            if family != "all":
                where += " AND event_name IN {types:Array(String)}"
                params["types"] = list(tech_insights.FAMILIES.get(family, tech_insights.SIGNALS))
            for expression, key, value in (
                (OPERATION, "operation", operation.strip()),
                (tech_insights.WORKER, "worker", worker.strip()),
                (tech_insights.MATCHED_EXCEPTION, "error_category", error_category.strip()),
            ):
                if value:
                    where += f" AND ({expression}) = {{{key}:String}}"
                    params[key] = value
            sort = f"{SORT_FIELDS[order_by]} {order_dir.upper()} NULLS LAST"
            if order_by != "timestamp":
                sort += ", timestamp DESC"
            rows = journal_locks.query_rows(client, table, f"""
                SELECT {EVENT_COLUMNS}
                FROM log_1c.{{table:Identifier}}
                WHERE {where}
                ORDER BY {sort}, {KEY_ORDER}
                LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
            """, {**params, "limit": limit + 1, "offset": offset})
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(503, "Не удалось загрузить события ТЖ.") from exc
        return {
            "date_from": start.isoformat(), "date_to": end.isoformat(),
            "events": [event_json(row) for row in rows[:limit]], "has_more": len(rows) > limit,
        }

    @router.get("/{system}/performance")
    def performance(
        system: System, date_from: str | None = None, date_to: str | None = None,
        event_name: str = Query("", max_length=80),
        min_sec: float | None = Query(None, ge=0, allow_inf_nan=False),
        view: Literal["legacy", "operations", "locks", "errors", "database"] = "legacy",
        target_sec: float = Query(1.0, gt=0, le=3600, allow_inf_nan=False),
        focus: list[str] = Query(default=[], max_length=7),
        client=Depends(client_dependency),
    ):
        table = journal_locks.TABLES[system]
        try:
            start, end = period(client, table, date_from, date_to, parse_date, 1 if view == "legacy" else 24)
            if view != "legacy":
                if any(len(name) > 512 for name in focus):
                    raise HTTPException(422, "Название операции не должно превышать 512 символов.")
                if view == "operations":
                    result = tech_insights.operations(client, table, start, end, target_sec, focus)
                elif view == "locks":
                    result = tech_insights.lock_metrics(client, table, start, end)
                elif view == "errors":
                    result = tech_insights.error_metrics(client, table, start, end)
                else:
                    result = {"events": [event_json(row) for row in tech_insights.slow_database(client, table, end)]}
                return {"date_from": start.isoformat(), "date_to": end.isoformat(), **result}
            where, params = filters(start, end, event_name.strip().upper(), "", None, "", "", min_sec, True)
            interval = 5 if end - start <= timedelta(hours=3) else 60 if end - start <= timedelta(days=2) else 1440
            rows = journal_locks.query_rows(client, table, f"""
                SELECT
                    toUnixTimestamp(toStartOfInterval(timestamp, INTERVAL {interval} MINUTE, 'Europe/Moscow')) AS bucket,
                    GROUPING(bucket) AS total, count() AS events, avgOrNull(duration_sec) AS avg_sec,
                    quantileTDigestOrNull(0.95)(duration_sec) AS p95_sec, maxOrNull(duration_sec) AS max_sec
                FROM log_1c.{{table:Identifier}}
                WHERE {where}
                GROUP BY GROUPING SETS ((bucket), ())
                ORDER BY total, bucket
            """, params)
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(503, "Не удалось рассчитать показатели ТЖ.") from exc
        summary = next(({k: v for k, v in row.items() if k not in ("bucket", "total")}
                        for row in rows if row["total"]), {"events": 0})
        return {
            "summary": summary, "bucket_minutes": interval,
            "timeline": [{"timestamp": journal_locks.journal_time(row["bucket"] * 1_000_000).isoformat(),
                          "events": row["events"], "p95_sec": row["p95_sec"]} for row in rows if not row["total"]],
        }

    @router.get("/{system}/event")
    def event(
        system: System, event_us: int = Query(ge=0, le=253402300799999999),
        event_name: str = Query(max_length=80), directory: str = Query(max_length=4096),
        source: str = Query(max_length=4096), line: int = Query(ge=0, le=2**64 - 1),
        related: bool = False,
        client=Depends(client_dependency),
    ):
        table = journal_locks.TABLES[system]
        text_fields = ("context", "sql", "sdbl", "exception", "description", "locks")
        previews = ", ".join(
            f"if(lengthUTF8({field}) > {limit}, concat(leftUTF8({field}, {limit}), '…'), {field}) AS {field}_preview"
            for field, limit in ((field, 600 if field == "locks" else 12000) for field in text_fields)
        )
        try:
            rows = journal_locks.query_rows(client, table, f"""
                SELECT {EVENT_COLUMNS}, p_processName, t_computerName, tableName, module, method, func,
                       osThread, dbpid, waitConnections, cpuTime_sec, memoryPeak, {tech_insights.WORKER} AS worker,
                       {previews}
                FROM log_1c.{{table:Identifier}}
                WHERE timestamp = fromUnixTimestamp64Micro({{event_us:Int64}}, 'Europe/Moscow')
                  AND event_name = {{event_name:String}} AND directory_name = {{directory:String}}
                  AND source_file = {{source:String}} AND line_number = {{line:UInt64}}
                LIMIT 1
            """, {"event_us": event_us, "event_name": event_name, "directory": directory,
                  "source": source, "line": line})
        except Exception as exc:
            raise HTTPException(503, "Не удалось загрузить детали события.") from exc
        if not rows:
            raise HTTPException(404, "Событие отсутствует в журнале.")
        result = event_json(rows[0])
        if related:
            try:
                trace = tech_insights.related_events(client, table, rows[0], EVENT_COLUMNS)
                result["related"] = {**trace, "events": [event_json(row) for row in trace["events"]]}
            except Exception:
                result["related"] = {"available": False, "error": True, "events": []}
        return result

    return router
