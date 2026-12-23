from functools import lru_cache

import clickhouse_connect
from clickhouse_connect.driver import Client

from app.core.config import get_settings


@lru_cache
def get_clickhouse_client() -> Client:
    settings = get_settings()
    return clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_username,
        password=settings.clickhouse_password,
        database=settings.clickhouse_database,
        secure=settings.clickhouse_secure,
        autogenerate_session_id=False,
        settings={"readonly": 1, "max_execution_time": settings.clickhouse_query_timeout},
        connect_timeout=10,
        send_receive_timeout=settings.clickhouse_query_timeout,
    )


def close_clickhouse_client() -> None:
    client = get_clickhouse_client()
    client.close()
    get_clickhouse_client.cache_clear()
