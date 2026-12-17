from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    project_name: str = "service-event-data-platform"
    environment: str = "development"
    log_level: str = "INFO"

    mongo_uri: str = (
        "mongodb://roadside_app:change_me_app_password"
        "@localhost:27017,localhost:27018,localhost:27019/roadside_ops"
        "?replicaSet=rs0&authSource=roadside_ops"
    )
    mongo_database: str = "roadside_ops"


@lru_cache
def get_settings() -> Settings:
    return Settings()
