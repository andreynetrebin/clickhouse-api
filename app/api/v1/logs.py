from typing import Annotated

from fastapi import APIRouter, Depends, Query

from app.core.security import require_api_key
from app.repositories.logs import SOURCES
from app.schemas.logs import Events, Summary
from app.services.logs import fetch

router = APIRouter(prefix="/logs", tags=["Diagnostics"], dependencies=[Depends(require_api_key)])


@router.get("")
def sources():
    return {key: dict(table=s.table, time=s.time, fields=s.fields, defaults=s.defaults.split(),
                      dimensions=s.dimensions.split(), search=s.search.split(), duration_ms=s.duration)
            for key, s in SOURCES.items()}


@router.get("/{source}/events")
def events(source: str, filters: Annotated[Events, Query()]):
    return fetch(source, filters)


@router.get("/{source}/summary")
def summary(source: str, filters: Annotated[Summary, Query()]):
    return fetch(source, filters)
