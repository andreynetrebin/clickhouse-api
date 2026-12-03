from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_username: str = "default"
    clickhouse_password: str = ""
    clickhouse_database: str = "log_1c"
    clickhouse_secure: bool = False

    # Empty key is allowed for local development; set API_KEY in any exposed deployment.
    api_key: str = ""
    api_max_limit: int = Field(default=5000, ge=1, le=50000)
    clickhouse_query_timeout: int = Field(default=60, ge=1, le=600)


@lru_cache
def get_settings() -> Settings:
    return Settings()
