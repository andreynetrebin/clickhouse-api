import base64
import binascii
import hashlib
import json
from datetime import timedelta, timezone
from threading import Lock
from time import monotonic

from clickhouse_connect.driver.external import ExternalData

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


# Retain a few versions so an open picker can finish a selection after ingestion adds a name.
_catalog_lock = Lock()
_catalogs = {}
_catalog = None
_catalog_until = 0


class StaleCatalog(Exception):
    pass


def read_filters(client):
    global _catalog, _catalog_until
    with _catalog_lock:
        if _catalog is not None and monotonic() < _catalog_until:
            return _catalog
        levels, names = client.query(f"""
            SELECT arraySort(groupUniqArrayIf(severity, severity != '')),
                   arraySort(groupUniqArrayIf(ifNull(event_name, ''), notEmpty(ifNull(event_name, ''))))
            FROM {TABLE}
            WHERE {PUBLISHED}
        """).result_rows[0]
        version = hashlib.sha256(json.dumps(names, ensure_ascii=False).encode("utf-8")).hexdigest()[:24]
        _catalog = {"levels": levels, "types": names, "catalog_version": version}
        _catalogs.pop(version, None)
        _catalogs[version] = names
        if len(_catalogs) > 4:
            del _catalogs[next(iter(_catalogs))]
        _catalog_until = monotonic() + 120
        return _catalog


def selected_event_names(client, selection):
    if not selection:
        return None
    version, dot, data = selection.partition(".")
    if not dot or len(version) != 24 or not data:
        raise ValueError("Invalid catalog token")
    try:
        mask = base64.b64decode(data + "=" * (-len(data) % 4), altchars=b"-_", validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ValueError("Invalid selection encoding") from exc
    with _catalog_lock:
        names = _catalogs.get(version)
    if names is None:
        catalog = read_filters(client)
        if catalog["catalog_version"] != version:
            raise StaleCatalog
        names = catalog["types"]
    if len(mask) != (len(names) + 7) // 8 or int.from_bytes(mask, "little").bit_length() > len(names):
        raise ValueError("Invalid selection length")
    selected = [name for index, name in enumerate(names) if mask[index // 8] & (1 << (index % 8))]
    if not selected:
        raise ValueError("Empty event selection")
    return selected


def read_events(client, start, end, level, event_type, search, offset, limit, order_by="event_time",
                order_dir="desc", *, event_types=None):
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
    query_options = {}
    if event_types is not None:
        # Send large selections in the request body to stay within the HTTP URL limit.
        data = "\n".join(json.dumps({"name": name}, ensure_ascii=False) for name in event_types)
        query_options["external_data"] = ExternalData(
            file_name="selected_journal_events",
            data=data.encode("utf-8"),
            fmt="JSONEachRow",
            structure="name String",
        )
        clauses.append("event_name IN (SELECT name FROM selected_journal_events)")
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
    """, parameters=params, **query_options)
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
