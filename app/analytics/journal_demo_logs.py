from datetime import timedelta, timezone

from .axelot_logs import MOSCOW, moscow_time

TABLE = "log_1c.jr_events_wms_full_demo"


def latest_timestamp(client):
    value = client.query(f"SELECT maxOrNull(event_time) FROM {TABLE}").result_rows[0][0]
    return moscow_time(value)


def read_filters(client):
    levels, event_names = client.query(f"""
        SELECT arraySort(groupUniqArrayIf(severity, severity != '')),
               arraySort(groupUniqArrayIf(ifNull(event_name, ''), notEmpty(ifNull(event_name, ''))))
        FROM {TABLE}
    """).result_rows[0]
    return {"levels": levels, "types": event_names}


def read_events(client, start, end, level, event_type, search, offset, limit):
    params = {
        "first_day": start.astimezone(MOSCOW).date(),
        "last_day": (end - timedelta(microseconds=1)).astimezone(MOSCOW).date(),
        "from_utc": start.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
        "to_utc": end.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
        "limit": limit + 1,
        "offset": offset,
    }
    clauses = []
    if level:
        clauses.append("severity = {level:String}")
        params["level"] = level
    if event_type:
        clauses.append("event_name = {event_type:String}")
        params["event_type"] = event_type
    if search:
        fields = ("event_name", "user_name", "computer", "metadata_name", "comment", "data_presentation")
        clauses.append("(" + " OR ".join(
            f"positionCaseInsensitiveUTF8(ifNull({field}, ''), {{search:String}}) > 0" for field in fields
        ) + ")")
        params["search"] = search
    where = "WHERE " + " AND ".join(clauses) if clauses else ""
    result = client.query(f"""
        SELECT event_time, toUnixTimestamp(event_time) AS event_epoch, toString(event_date) AS log_date,
               source_id, toString(attempt_id) AS attempt_id, source_file, toString(source_row) AS source_line,
               severity AS level, event_name, event_code, user_name, metadata_name,
               leftUTF8(if(comment = '', data_presentation, comment), 180) AS preview
        FROM {TABLE} FINAL
        PREWHERE event_date BETWEEN {{first_day:Date32}} AND {{last_day:Date32}}
             AND event_time >= toDateTime64({{from_utc:String}}, 6, 'UTC')
             AND event_time < toDateTime64({{to_utc:String}}, 6, 'UTC')
        {where}
        ORDER BY event_time DESC, source_id, event_date, source_file, attempt_id, source_row
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt64}}
    """, parameters=params)
    rows = list(result.named_results())
    return {"has_more": len(rows) > limit, "events": [serialize(row) for row in rows[:limit]]}


def read_event(client, log_date, source_id, event_epoch, source_file, attempt_id, source_row):
    result = client.query(f"""
        SELECT event_time, severity AS level, event_code, event_name, transaction_status, transaction_raw,
               user_name, computer, application, toString(connection_id) AS connection_id,
               toString(session_id) AS session_id, metadata_name, server, main_port, sync_port,
               comment, data_presentation, data_raw, raw_record, unresolved_refs,
               source_file, toString(source_row) AS source_line
        FROM {TABLE} FINAL
        WHERE source_id = {{source_id:String}} AND event_date = {{log_date:Date32}}
          AND event_time = toDateTime({{event_epoch:UInt32}}, 'UTC')
          AND source_file = {{source_file:String}} AND attempt_id = {{attempt_id:UUID}}
          AND source_row = {{source_row:UInt64}}
        LIMIT 1
    """, parameters={
        "log_date": log_date, "source_id": source_id, "event_epoch": event_epoch,
        "source_file": source_file, "attempt_id": attempt_id, "source_row": source_row,
    })
    return next((serialize(row) for row in result.named_results()), None)


def serialize(row):
    row["timestamp"] = moscow_time(row.pop("event_time")).isoformat(timespec="seconds")
    return row
