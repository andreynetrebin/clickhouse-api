"""Aggregates over the technology log used by the diagnostics dashboard."""
from datetime import timedelta

from . import journal_locks as locks

DB = ("DBMSSQL", "DBPOSTGRS", "DBORACLE", "DB2", "DBSQLITE")
LOCK = ("TLOCK", "TTIMEOUT", "TDEADLOCK")
FAMILIES = {
    "calls": ("CALL", "SCALL"),
    "database": ("SDBL", *DB),
    "locks": LOCK,
    "errors": ("EXCP",),
    "admin": ("ADMIN", "PROC"),
}
SIGNALS = sum(FAMILIES.values(), ())
TRACE_TYPES = (FAMILIES["calls"], ("SDBL",), DB, LOCK, ("EXCP",), FAMILIES["admin"])
TRACE_CATEGORY = "multiIf(" + ", ".join(
    f"event_name IN ({', '.join(repr(kind) for kind in kinds)}), {index}"
    for index, kinds in enumerate(TRACE_TYPES)
) + ", 0)"
WORKER = "extract(directory_name, '[^/]+$')"
OPERATION = """
    if(method != '', if(module != '' AND NOT startsWith(method, concat(module, '.')),
        concat(module, '.', method), method), if(func != '', func, module))
"""
MATCHED_EXCEPTION = """
    coalesce(nullIf(if(category = 'other', '', category), ''),
        nullIf(extract(exception, '^([A-Za-z_][A-Za-z_0-9.:]{2,100})(?:$|[ :])'), ''),
        'Категория не указана')
"""
FROM = "FROM log_1c.{table:Identifier}"
WINDOW = "timestamp >= fromUnixTimestamp64Micro({start:Int64}) AND timestamp < fromUnixTimestamp64Micro({end:Int64})"
HOUR = "toUnixTimestamp(toStartOfHour(timestamp))"


def window_params(start, end):
    return {"start": locks.epoch_us(start), "end": locks.epoch_us(end)}


def iso_hour(epoch):
    return locks.journal_time(epoch * 1_000_000).isoformat()


def operations(client, table, start, end, target, focus):
    step = 5 if end - start <= timedelta(hours=3) else 60
    focus = [value.strip() for value in focus if value.strip()]
    params = {**window_params(start, end), "target": target, "focus": focus}
    rows = locks.query_rows(client, table, f"""
        SELECT bucket, operation, GROUPING(bucket, operation) AS kind, count() AS calls,
               quantilesTDigest(0.50, 0.95, 0.99)(duration_sec) AS percentiles,
               (countIf(duration_sec <= {{target:Float64}}) +
                    0.5 * countIf(duration_sec > {{target:Float64}} AND duration_sec <= 4 * {{target:Float64}}))
                    / count() AS apdex,
               sum(duration_sec) AS total_sec, count(cpuTime_sec) AS cpu_samples,
               sum(cpuTime_sec) AS cpu_sec, maxOrNull(memoryPeak) AS memory_peak
        FROM (
            SELECT toUnixTimestamp(toStartOfInterval(timestamp, INTERVAL {step} MINUTE, 'Europe/Moscow')) AS bucket,
                   {OPERATION} AS operation, duration_sec, cpuTime_sec, memoryPeak
            {FROM}
            PREWHERE {WINDOW} AND event_name = 'CALL'
            WHERE duration_sec > 0 AND isFinite(duration_sec)
        )
        WHERE empty({{focus:Array(String)}}) OR has({{focus:Array(String)}}, operation)
        GROUP BY GROUPING SETS ((bucket), (operation), ())
        HAVING calls > 0 AND (kind != 2 OR operation != '')
        ORDER BY kind, if(kind = 2, total_sec, 0) DESC, bucket, operation
        LIMIT 400 BY kind
    """, params)
    summary = next((row for row in rows if row["kind"] == 3), {})
    samples = [{
        "timestamp": iso_hour(row["bucket"]), "calls": row["calls"], "p95_sec": row["percentiles"][1],
    } for row in rows if row["kind"] == 1]
    by_operation = [{key: value for key, value in row.items() if key not in ("bucket", "kind")}
                    for row in rows if row["kind"] == 2][:7]
    public_summary = {key: value for key, value in summary.items() if key not in ("bucket", "kind", "operation")}
    return {"summary": public_summary, "operations": by_operation, "timeline": samples,
            "bucket_minutes": step, "target_sec": target}


def lock_metrics(client, table, start, end):
    # Raw TLOCK entries count recorded lock events. Waits, timeouts and deadlocks
    # are deduplicated the same way as on the dedicated lock pages.
    rows = locks.query_rows(client, table, f"""
        SELECT hour, sum(lock_count) AS lock_count, sum(waits) AS waits,
               sum(lock_wait_sec) AS lock_wait_sec, sum(timeouts) AS timeouts, sum(deadlocks) AS deadlocks
        FROM (
            SELECT {HOUR} AS hour, count() AS lock_count, 0 AS waits,
                   0.0 AS lock_wait_sec, 0 AS timeouts, 0 AS deadlocks
            {FROM}
            PREWHERE {WINDOW} AND event_name = 'TLOCK'
            GROUP BY hour
            UNION ALL
            SELECT {HOUR} AS hour, 0 AS lock_count, countIf(event_name = 'TLOCK') AS waits,
                   sumIf(duration_sec, event_name = 'TLOCK' AND duration_sec > 0) AS lock_wait_sec,
                   countIf(event_name = 'TTIMEOUT') AS timeouts, countIf(event_name = 'TDEADLOCK') AS deadlocks
            FROM (
                SELECT timestamp, event_name, duration_sec, p_processName, t_connectID, waitConnections,
                       deadlockConnectionIntersections, {WORKER} AS worker
                {FROM}
                PREWHERE {WINDOW} AND event_name IN ('TLOCK', 'TTIMEOUT', 'TDEADLOCK')
                WHERE event_name != 'TLOCK' OR {locks.WAIT_CONDITION}
                GROUP BY {locks.EVENT_KEY}
            )
            GROUP BY hour
        )
        GROUP BY hour ORDER BY hour
    """, window_params(start, end))
    keys = ("lock_count", "waits", "lock_wait_sec", "timeouts", "deadlocks")
    return {"summary": {key: sum(row[key] for row in rows) for key in keys},
            "timeline": [{"timestamp": iso_hour(row["hour"]), **{key: row[key] for key in keys}} for row in rows]}


def error_metrics(client, table, start, end):
    last_day = end - timedelta(days=1)
    params = {**window_params(min(start, last_day), end), "selected": locks.epoch_us(start),
              "day": locks.epoch_us(last_day), "recent": locks.epoch_us(end - timedelta(minutes=30)),
              "prior": locks.epoch_us(end - timedelta(hours=1))}
    rows = locks.query_rows(client, table, f"""
        SELECT hour, error_category, user, session, worker, connection,
               GROUPING(hour, error_category, user, session, worker, connection) AS kind,
               countIf(timestamp >= fromUnixTimestamp64Micro({{selected:Int64}})) AS errors,
               countIf(timestamp >= fromUnixTimestamp64Micro({{day:Int64}})) AS last_day,
               countIf(timestamp >= fromUnixTimestamp64Micro({{recent:Int64}})) AS last_30min,
               countIf(timestamp >= fromUnixTimestamp64Micro({{prior:Int64}})
                       AND timestamp < fromUnixTimestamp64Micro({{recent:Int64}})) AS prior_30min
        FROM (
            SELECT timestamp, {HOUR} AS hour, {MATCHED_EXCEPTION} AS error_category,
                   usr AS user, sessionID AS session, {WORKER} AS worker, coalesce(t_connectID, 0) AS connection
            {FROM}
            PREWHERE {WINDOW} AND event_name = 'EXCP'
        )
        GROUP BY GROUPING SETS ((hour), (error_category), (user), (session, worker, connection), ())
        HAVING kind = 63 OR (errors > 0 AND (kind != 55 OR user != '')
                              AND (kind != 56 OR session != '' OR connection > 0))
        ORDER BY kind, if(kind = 31, 0, errors) DESC, hour,
                 error_category, user, session, worker, connection
        LIMIT 400 BY kind
    """, params)
    totals = next((row for row in rows if row["kind"] == 63), {})
    summary = {key: totals.get(key, 0) for key in ("errors", "last_day", "last_30min", "prior_30min")}
    return {"summary": summary,
            "timeline": [{"timestamp": iso_hour(row["hour"]), "errors": row["errors"]} for row in rows if row["kind"] == 31],
            "categories": [{"category": row["error_category"], "errors": row["errors"]} for row in rows if row["kind"] == 47][:7],
            "users": [{"user": row["user"], "errors": row["errors"]} for row in rows if row["kind"] == 55][:7],
            "sessions": [{key: row[key] for key in ("session", "worker", "connection", "errors")}
                         for row in rows if row["kind"] == 56][:7]}


def slow_database(client, table, end):
    start = end - timedelta(days=1)
    return locks.query_rows(client, table, f"""
        SELECT * EXCEPT (sql, sdbl), leftUTF8(if(sql = '', sdbl, sql), 220) AS query_preview
        FROM (
            SELECT toUnixTimestamp64Micro(timestamp) AS event_us, event_name, duration_sec, sql, sdbl,
                   directory_name, source_file, line_number, usr, sessionID, t_connectID, dbpid
            {FROM}
            PREWHERE {WINDOW} AND event_name IN {{types:Array(String)}}
            WHERE duration_sec > 0 AND isFinite(duration_sec)
            ORDER BY duration_sec DESC, timestamp DESC, directory_name, source_file, line_number
            LIMIT 10
        )
        ORDER BY duration_sec DESC, event_us DESC, directory_name, source_file, line_number
    """, {**window_params(start, end), "types": list(DB)})


def related_events(client, table, anchor, columns):
    end = locks.journal_time(anchor["event_us"])
    duration = max(0, min(anchor["duration_sec"], 1800))
    start = end - timedelta(seconds=max(duration, 30))
    stop = end + timedelta(seconds=30, microseconds=1)
    worker = anchor["worker"]
    session = anchor["sessionID"]
    thread = anchor["osThread"] or 0
    connection = anchor["t_connectID"] or 0
    if not (session or (worker and (connection or thread))):
        return {"events": [], "available": False}
    rows = locks.query_rows(client, table, f"""
        SELECT {columns}, {WORKER} AS worker, {TRACE_CATEGORY} AS trace_category,
               multiIf({{session:String}} != '' AND sessionID = {{session:String}}, 'session',
                       worker = {{worker:String}} AND {{connection:UInt32}} > 0 AND t_connectID = {{connection:UInt32}}, 'connection',
                       'thread') AS match
        {FROM}
        PREWHERE {WINDOW} AND event_name IN {{types:Array(String)}}
        WHERE (({{session:String}} != '' AND sessionID = {{session:String}})
           OR ({{worker:String}} != '' AND worker = {{worker:String}}
                AND ({{session:String}} = '' OR sessionID = '' OR sessionID = {{session:String}})
                AND (({{connection:UInt32}} > 0 AND t_connectID = {{connection:UInt32}})
                  OR ({{thread:UInt32}} > 0 AND osThread = {{thread:UInt32}}))))
          AND (event_name != 'TLOCK' OR {locks.WAIT_CONDITION})
          AND (event_us, event_name, directory_name, source_file, line_number)
                != ({{anchor_us:Int64}}, {{anchor_name:String}}, {{anchor_dir:String}}, {{anchor_file:String}}, {{anchor_line:UInt64}})
        ORDER BY abs(event_us - {{anchor_us:Int64}}), timestamp, directory_name, source_file, line_number
        LIMIT 11 BY trace_category
    """, {**window_params(start, stop), "types": list(SIGNALS), "worker": worker, "thread": thread,
          "session": session, "connection": connection, "anchor_us": anchor["event_us"],
          "anchor_name": anchor["event_name"], "anchor_dir": anchor["directory_name"],
          "anchor_file": anchor["source_file"], "anchor_line": anchor["line_number"]})
    counts = {}
    events = []
    for row in rows:
        category = row.pop("trace_category")
        counts[category] = counts.get(category, 0) + 1
        if counts[category] <= 10:
            events.append(row)
    events.sort(key=lambda row: row["event_us"])
    return {"available": True, "date_from": start.isoformat(), "date_to": stop.isoformat(),
            "has_more": len(events) < len(rows), "events": events}
