from dataclasses import dataclass
from datetime import timedelta, timezone

from fastapi import HTTPException

from app.schemas.tech import ALLOWED_FIELDS
from app.core.config import get_settings
from app.db.clickhouse import get_clickhouse_client
from app.schemas.logs import Events, PairSearch


@dataclass(frozen=True)
class Source:
    table: str
    time: str
    tie: str
    defaults: str
    dimensions: str
    extra: str
    search: str
    duration: str | None = None

    @property
    def fields(self):
        return sorted(set((self.defaults + " " + self.dimensions + " " + self.extra).split()))


def tech(table):
    return Source(table, "timestamp", "directory_name, source_file, line_number",
                  "timestamp event_name duration_sec usr sessionID t_connectID module method",
                  "event_name directory_name usr sessionID t_connectID module method func "
                  "severity category t_computerName p_processName tableName",
                  " ".join(sorted(ALLOWED_FIELDS)), "exception description context", "duration_sec * 1000")


SOURCES = {
    "tj-wms": tech("tj_events_wms"),
    "tj-ut": tech("tj_events_ut"),
    "jr-wms": Source(
        "jr_events_wms_full_demo", "event_time", "source_id, source_file, attempt_id, source_row",
        "event_time source_id event_name severity user_name session_id connection_id metadata_name",
        "source_id event_name severity user_name computer application transaction_status "
        "connection_id session_id metadata_name server",
        "source_file attempt_id source_row comment data_presentation data_raw raw_record source_timezone",
        "comment data_presentation"),
    "axelot": Source(
        "axelot_tsd_logs", "timestamp", "source_id, event_id",
        "timestamp source_id event_id level operation service_method correlation_id elapsed_ms processing_ms",
        "source_id level logger type operation imei client_ip message_id correlation_id service_name service_method",
        "source_file source_line thread_id context actions message payload_error raw_payload "
        "request_json decoded_parameter_json correlation_inferred has_payload",
        "message payload_error", "elapsed_ms"),
    "pairs": Source(
        "jr_events_wms_pairs", "request_ts", "row_id",
        "request_ts row_id request_id method action device pair_status processing_ms elapsed_ms",
        "method action device terminal user_name session_id connection_id pair_status",
        "response_ts request_file response_file request_body_json response_body_json",
        "request_body_json response_body_json", "elapsed_ms"),
    "errors": Source(
        "jr_events_wms_errors", "event_ts", "device, method, source_file, comment_raw, terminal, user_name, session_id, connection_id",
        "event_ts method device terminal user_name session_id connection_id comment_raw",
        "method device terminal user_name session_id connection_id", "source_file", "comment_raw"),
}


def check(ok, message):
    if not ok:
        raise HTTPException(422, message)


def micros(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def query_rows(source, f):
    if source not in SOURCES:
        raise HTTPException(404, "Unknown log source")
    s = SOURCES[source]
    check(timedelta(0) < f.date_to - f.date_from <= timedelta(days=1), "Expected period in (0, 24h]")
    check(f.limit <= get_settings().api_max_limit, "Limit exceeds API_MAX_LIMIT")
    start = "toDateTime64({start:String}, 6, 'UTC')"
    end = "toDateTime64({end:String}, 6, 'UTC')"
    clauses = [f"{s.time} >= {start}", f"{s.time} < {end}"]
    params = dict(start=micros(f.date_from), end=micros(f.date_to), n=f.limit + 1)
    if source == "axelot":
        clauses.append(f"event_date BETWEEN toDate({start}, 'Europe/Moscow') AND toDate({end}, 'Europe/Moscow')")
    for i, item in enumerate(f.where):
        key, sep, value = item.partition("=")
        check(sep and key in s.dimensions.split() and len(value) <= 512, "Invalid dimension filter")
        col = f"`{key}`"
        if key == "t_connectID" or (source == "jr-wms" and key in ("connection_id", "session_id")):
            col = f"toString({col})"
        clauses.append(f"{col} = {{v{i}:String}}")
        params[f"v{i}"] = value
    if f.text:
        columns = s.search.split()
        if isinstance(f, PairSearch) and f.search_in != "both":
            columns = [f"{f.search_in}_body_json"]
        clauses.append("(" + " OR ".join(
            f"positionCaseInsensitiveUTF8(`{k}`, {{term:String}}) > 0" for k in columns) + ")")
        params["term"] = f.text
    if f.min_ms is not None:
        check(s.duration, "No duration for this source")
        clauses.append(f"({s.duration}) >= {{threshold:Float64}}")
        params["threshold"] = f.min_ms

    base = f"FROM `{s.table}` WHERE " + " AND ".join(clauses)
    if isinstance(f, Events):
        fields = s.defaults.split() if f.fields is None else [x.strip() for x in f.fields.split(",")]
        check(set(fields) <= set(s.fields), "Invalid fields")
        select = ", ".join(f"`{k}`" for k in dict.fromkeys([s.time, *fields]))
        order = f"{s.time} DESC, {s.tie}"
        if f.sort == "slowest":
            check(s.duration, "No duration for this source")
            order = f"({s.duration}) DESC NULLS LAST, " + order
        sql = f"SELECT {select} {base} ORDER BY {order} LIMIT {{n:UInt32}} OFFSET {{skip:UInt32}}"
        params["skip"] = f.offset
    else:
        keys, group = [], []
        if f.bucket:
            unit = f.bucket.upper()
            keys.append(f"toStartOfInterval({s.time}, INTERVAL 1 {unit}, 'UTC') AS bucket_utc")
            group.append("bucket_utc")
        if f.group_by is not None:
            check(f.group_by in s.dimensions.split(), "Invalid group_by")
            keys.append(f"`{f.group_by}` AS dimension")
            group.append("dimension")
        metrics = ["count() AS events"]
        if s.duration:
            d = f"toFloat64({s.duration})"
            metrics.extend([f"count({d}) AS measured", f"maxOrNull({d}) AS max_ms",
                            f"quantilesTDigest(0.5, 0.95, 0.99)({d}) AS percentiles_ms"])
        sql = f"SELECT {', '.join(keys + metrics)} {base}"
        if group:
            sql += " GROUP BY " + ", ".join(group)
            order = ["bucket_utc DESC"] if f.bucket else []
            if f.group_by:
                order.extend(["events DESC", "dimension"])
            sql += " ORDER BY " + ", ".join(order)
        sql += " LIMIT {n:UInt32} OFFSET {skip:UInt32}"
        params["skip"] = f.offset

    try:
        result = get_clickhouse_client().query(sql, parameters=params, settings={
            "readonly": 1, "max_execution_time": get_settings().clickhouse_query_timeout})
        rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    except Exception as exc:
        raise HTTPException(502, "ClickHouse query failed") from exc
    return rows
