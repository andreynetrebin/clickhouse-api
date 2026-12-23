from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class Filters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    date_from: AwareDatetime
    date_to: AwareDatetime
    where: list[str] = Field(default_factory=list, max_length=10, description="Repeat column=value")
    text: str | None = Field(None, min_length=2, max_length=256)
    min_ms: float | None = Field(None, ge=0, allow_inf_nan=False)
    limit: int = Field(100, ge=1, le=1000)


class Page(Filters):
    fields: str | None = None
    offset: int = Field(0, ge=0, le=10000)


class Events(Page):
    sort: Literal["recent", "slowest"] = "recent"


class Summary(Filters):
    offset: int = Field(0, ge=0, le=10000)
    group_by: str | None = None
    bucket: Literal["minute", "hour", "day"] | None = None


class Search(Events):
    text: str = Field(min_length=2, max_length=256)


class Timeline(Summary):
    bucket: Literal["minute", "hour", "day"] = "minute"


class Top(Filters):
    group_by: str
    offset: int = Field(0, ge=0, le=10000)

    @property
    def bucket(self):
        return None


class Trace(BaseModel):
    model_config = ConfigDict(extra="forbid")
    date_from: AwareDatetime
    date_to: AwareDatetime
    session_id: int = Field(ge=0, le=2**63 - 1)
    connection_id: int | None = Field(None, ge=0, le=2**32 - 1)
    limit: int = Field(50, ge=1, le=200)


class PairSearch(Search):
    search_in: Literal["request", "response", "both"] = "both"
