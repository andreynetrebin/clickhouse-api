from datetime import timedelta, timezone

from .axelot_logs import MOSCOW, moscow_time

TABLE = "log_1c.journal_events_raw"
# Apply the publication rule from log_1c.journal_events while pruning by raw-table keys.
PUBLISHED = """
    (source_id, source_file, attempt_id) IN (
        SELECT source_id, source_file, argMax(attempt_id, tuple(loaded_at, attempt_id))
        FROM log_1c.journal_files
        GROUP BY source_id, source_file
        HAVING uniqExact(tuple(file_sha256, dictionary_id, source_timezone)) = 1
    )
"""
MESSAGE = "if(comment = '', data_presentation, comment)"
SORT_FIELDS = {
    "event_time": "event_time",
    "severity": (
        "transform(toString(severity), ['I', 'W', 'E', 'N'], "
        "['Информация', 'Предупреждение', 'Ошибка', 'Примечание'], toString(severity))"
    ),
    "event_name": "if(empty(ifNull(event_name, '')), toString(event_code), ifNull(event_name, ''))",
    "user_name": "nullIf(user_name, '')",
    "comment": "nullIf(preview, '')",
}


def latest_timestamp(client):
    days = client.query(f"SELECT DISTINCT event_date FROM {TABLE} ORDER BY event_date DESC").result_rows
    for (day,) in days:
        value = client.query(f"""
            SELECT maxOrNull(event_time)
            FROM {TABLE}
            PREWHERE event_date = {{day:Date32}}
            WHERE {PUBLISHED}
        """, parameters={"day": day}).result_rows[0][0]
        if value is not None:
            return moscow_time(value)
    return None


def read_filters(client):
    levels, event_names = client.query(f"""
        SELECT arraySort(groupUniqArrayIf(severity, severity != '')),
               arraySort(groupUniqArrayIf(ifNull(event_name, ''), notEmpty(ifNull(event_name, ''))))
        FROM {TABLE}
        WHERE {PUBLISHED}
    """).result_rows[0]
    return {"levels": levels, "types": event_names}


def read_events(client, start, end, level, event_type, search, offset, limit, order_by="event_time", order_dir="desc"):
    params = {
        "first_day": start.astimezone(MOSCOW).date(),
        "last_day": (end - timedelta(microseconds=1)).astimezone(MOSCOW).date(),
        "from_utc": start.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
        "to_utc": end.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
        "limit": limit + 1,
        "offset": offset,
    }
    clauses = [PUBLISHED]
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
    direction = {"asc": "ASC", "desc": "DESC"}[order_dir]
    sort = f"{SORT_FIELDS[order_by]} {direction} NULLS LAST"
    if order_by != "event_time":
        sort += ", event_time DESC"
    result = client.query(f"""
        SELECT event_time, toUnixTimestamp(event_time) AS event_epoch, toString(event_date) AS log_date,
               source_id, toString(attempt_id) AS attempt_id, source_file, toString(source_row) AS source_line,
               severity AS level, event_name, event_code, user_name, metadata_name,
               leftUTF8({MESSAGE}, 180) AS preview
        FROM {TABLE} FINAL
        PREWHERE event_date BETWEEN {{first_day:Date32}} AND {{last_day:Date32}}
             AND event_time >= toDateTime64({{from_utc:String}}, 6, 'UTC')
             AND event_time < toDateTime64({{to_utc:String}}, 6, 'UTC')
        WHERE {" AND ".join(clauses)}
        ORDER BY {sort}, source_id, event_date, source_file, attempt_id, source_row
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
        PREWHERE source_id = {{source_id:String}} AND event_date = {{log_date:Date32}}
          AND event_time = toDateTime({{event_epoch:UInt32}}, 'UTC')
          AND source_file = {{source_file:String}} AND attempt_id = {{attempt_id:UUID}}
          AND source_row = {{source_row:UInt64}}
        WHERE {PUBLISHED}
        LIMIT 1
    """, parameters={
        "log_date": log_date, "source_id": source_id, "event_epoch": event_epoch,
        "source_file": source_file, "attempt_id": attempt_id, "source_row": source_row,
    })
    return next((serialize(row) for row in result.named_results()), None)


def serialize(row):
    row["timestamp"] = moscow_time(row.pop("event_time")).isoformat(timespec="seconds")
    return row
