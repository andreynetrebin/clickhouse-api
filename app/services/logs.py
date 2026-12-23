from datetime import timedelta

from fastapi import HTTPException

from app.repositories.logs import query_rows
from app.schemas.logs import Events, Trace


def fetch(source, f):
    rows = query_rows(source, f)
    for row in rows:
        if row.get("measured") == 0:
            row["percentiles_ms"] = None
    return {"data": rows[:f.limit], "has_more": len(rows) > f.limit}


def trace_wms(params: Trace):
    """Match identifiers within a short window; each source has an independent limit."""
    if params.date_to - params.date_from > timedelta(hours=1):
        raise HTTPException(422, "Trace window cannot exceed one hour")
    result = {}
    for key in ("tj-wms", "jr-wms", "pairs", "errors"):
        session, connection = ("sessionID", "t_connectID") if key == "tj-wms" else ("session_id", "connection_id")
        where = [f"{session}={params.session_id}"]
        if params.connection_id is not None:
            where.append(f"{connection}={params.connection_id}")
        result[key] = fetch(key, Events(date_from=params.date_from, date_to=params.date_to,
                                        where=where, limit=params.limit))
    return {"sources": result}
