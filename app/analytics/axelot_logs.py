from datetime import timedelta, timezone

TABLE = "log_1c.axelot_tsd_logs"
MOSCOW = timezone(timedelta(hours=3))
SORT_FIELDS = {
    "timestamp": "timestamp",
    "level": "level",
    "type": (
        "transform(toString(type), ['request', 'response', 'service_start', 'service_complete', 'log'], "
        "['Запрос', 'Ответ', 'Начало вызова', 'Завершение вызова', 'Запись журнала'], toString(type))"
    ),
    "operation": "nullIf(if(operation = '', service_name, operation), '')",
    "message": "message",
}


def moscow_time(value):
    if value is not None:
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(MOSCOW)
    return None


def latest_timestamp(client):
    rows = client.query(f"""
        SELECT toTimeZone(maxOrNull(timestamp), 'UTC')
        FROM {TABLE}
    """).result_rows
    return moscow_time(rows[0][0])


def read_filters(client):
    levels, types = client.query(f"""
        SELECT arraySort(groupUniqArrayIf(level, level != '')),
               arraySort(groupUniqArrayIf(type, type != ''))
        FROM {TABLE} FINAL
    """).result_rows[0]
    return {"levels": levels, "types": types}


def read_events(client, start, end, level, event_type, search, offset, limit, order_by="timestamp", order_dir="desc"):
    params = {
        "first_day": start.astimezone(MOSCOW).date(),
        "last_day": (end - timedelta(microseconds=1)).astimezone(MOSCOW).date(),
        "from_utc": start.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
        "to_utc": end.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
    }
    clauses = [
        "timestamp >= toDateTime64({from_utc:String}, 6, 'UTC')",
        "timestamp < toDateTime64({to_utc:String}, 6, 'UTC')",
    ]
    if level:
        clauses.append("level = {level:String}")
        params["level"] = level
    if event_type:
        clauses.append("type = {event_type:String}")
        params["event_type"] = event_type
    if search:
        fields = ("message", "operation", "service_name", "imei", "message_id", "correlation_id", "client_ip")
        clauses.append("(" + " OR ".join(
            f"positionCaseInsensitiveUTF8(ifNull({field}, ''), {{search:String}}) > 0" for field in fields
        ) + ")")
        params["search"] = search
    selection = f"""
        FROM {TABLE} FINAL
        PREWHERE event_date BETWEEN {{first_day:Date}} AND {{last_day:Date}}
        WHERE {" AND ".join(clauses)}
    """
    total = client.query(f"SELECT count() {selection}", parameters=params).result_rows[0][0]
    direction = {"asc": "ASC", "desc": "DESC"}[order_dir]
    order = [f"{SORT_FIELDS[order_by]} {direction} NULLS LAST"]
    if order_by == "operation":
        order.append(f"imei {direction} NULLS LAST")
    if order_by != "timestamp":
        order.append("timestamp DESC")
    order.extend(("source_id", "event_id"))
    rows = client.query(f"""
        SELECT toString(event_date) AS log_date, source_id, toString(event_id) AS id,
               toTimeZone(timestamp, 'UTC') AS event_utc, level, type, operation,
               service_name, imei, leftUTF8(message, 180) AS preview
        {selection}
        ORDER BY {", ".join(order)}
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt64}}
    """, parameters={**params, "limit": limit, "offset": offset})
    return {"total": total, "events": [serialize(row) for row in rows.named_results()]}


def read_event(client, log_date, source, event_id):
    result = client.query(f"""
        SELECT toTimeZone(timestamp, 'UTC') AS event_utc, source_id, source_file,
               source_line, thread_id, level, logger, context, type, operation,
               client_ip, imei, message_id, correlation_id, correlation_inferred,
               service_name, service_method, processing_ms, elapsed_ms, actions,
               message, payload_error, raw_payload, request_json, decoded_parameter_json
        FROM {TABLE} FINAL
        WHERE event_date = {{log_date:Date}} AND source_id = {{source:String}}
          AND event_id = {{event_id:FixedString(64)}}
        LIMIT 1
    """, parameters={"log_date": log_date, "source": source, "event_id": event_id})
    return next((serialize(row) for row in result.named_results()), None)


def serialize(row):
    value = moscow_time(row.pop("event_utc"))
    row["timestamp"] = value.isoformat(timespec="milliseconds") if value is not None else None
    return row
