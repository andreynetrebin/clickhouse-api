"""Versioned data API. Legacy adapters keep their original response formats."""
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query

from app.analytics import routes as analytics
from app.api.v1.logs import sources
from app.api.v1.wms import tsd_registration_events as tsd
from app.core.security import require_api_key
from app.schemas.logs import Events, Page, PairSearch, Search, Summary, Timeline, Top, Trace
from app.services.logs import fetch, trace_wms

router = APIRouter(dependencies=[Depends(require_api_key)])
System = Literal["ut", "wms"]


def register_source(prefix: str, key: str, tag: str):
    routes = APIRouter(prefix=prefix, tags=[tag])

    @routes.get("/events")
    def events(filters: Annotated[Events, Query()]):
        return fetch(key, filters)

    search_model = PairSearch if key == "pairs" else Search

    @routes.get("/search")
    def search(filters: Annotated[search_model, Query()]):
        return fetch(key, filters)

    @routes.get("/summary")
    def summary(filters: Annotated[Summary, Query()]):
        return fetch(key, filters)

    @routes.get("/timeline")
    def timeline(filters: Annotated[Timeline, Query()]):
        return fetch(key, filters)

    @routes.get("/top")
    def top(filters: Annotated[Top, Query()]):
        return fetch(key, filters)

    @routes.get("/filters", summary="Values and counts for group_by")
    def filters(filters: Annotated[Top, Query()]):
        return fetch(key, filters)

    router.include_router(routes)


register_source("/tj/wms", "tj-wms", "ТЖ WMS")
register_source("/tj/ut", "tj-ut", "ТЖ УТ")
register_source("/jr/wms", "jr-wms", "ЖР WMS")
register_source("/axelot", "axelot", "Axelot")
register_source("/tsd/pairs", "pairs", "ТСД")
register_source("/tsd/errors", "errors", "ТСД")


@router.get("/performance/{system}/summary", tags=["Performance"])
def performance(system: System, filters: Annotated[Summary, Query()]):
    return fetch(f"tj-{system}", filters)


@router.get("/performance/{system}/timeline", tags=["Performance"])
def performance_timeline(system: System, filters: Annotated[Timeline, Query()]):
    return fetch(f"tj-{system}", filters)


@router.get("/performance/{system}/top", tags=["Performance"], summary="Slowest tech log events")
def slowest(system: System, filters: Annotated[Page, Query()]):
    return fetch(f"tj-{system}", Events(**filters.model_dump(), sort="slowest"))


@router.get("/diagnostics/wms/trace", tags=["Diagnostics"], summary="WMS session matches within one hour")
def trace(filters: Annotated[Trace, Query()]):
    return trace_wms(filters)


for path, handler, tag in [
    ("/metadata", sources, "Metadata"),
    ("/metadata/sources", sources, "Metadata"),
    ("/locks/{system}/events", analytics.lock_events, "Locks"),
    ("/locks/{system}/summary", analytics.lock_summary, "Locks"),
    ("/locks/{system}/event", analytics.lock_event, "Locks"),
    ("/axelot/event", analytics.wms_axelot_event, "Axelot"),
    ("/jr/wms/event", analytics.wms_journal_demo_event, "ЖР WMS"),
    ("/tsd/pairs", tsd.list_pairs, "ТСД"),
    ("/tsd/errors", tsd.list_errors, "ТСД"),
    ("/tsd/pairs/export", tsd.export_pairs, "ТСД"),
    ("/tsd/pairs/by-row-id/{row_id}", tsd.get_pair_by_row_id, "ТСД"),
    ("/tsd/pairs/{request_id}", tsd.get_pair, "ТСД"),
]:
    router.add_api_route(path, handler, methods=["GET"], tags=[tag])
