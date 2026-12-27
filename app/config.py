from functools import lru_cache
import os

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/tomato"
    db_pool_size: int = 5
    db_max_overflow: int = 10
    redis_url: str = "redis://localhost:6379/0"
    redis_max_connections: int = 100
    redis_pubsub_max_connections: int = 200
    jwt_secret: str = "dev-jwt-secret-change-me"
    jwt_ttl_seconds: int = 86400
    payment_webhook_secret: str = ""
    enable_eval: bool = False
    admin_email: str = ""
    admin_password: str = ""
    dispatch_radius_km: float = 5.0
    offer_ttl_s: int = 30
    rider_speed_kmh: float = 20.0
    road_factor: float = 1.3
    prep_time_min: float = 15.0
    llm_base_url: str = ""
    llm_api_key: str = ""
    llm_model: str = ""
    rate_limit_per_min: int = 30

    @model_validator(mode="before")
    @classmethod
    def blank_values_use_defaults(cls, data):
        if isinstance(data, dict):
            return {k: v for k, v in data.items() if v != ""}
        return data


def validate_runtime_secrets(settings: Settings, *, production: bool) -> None:
    """Refuse to run production auth with the documented development key."""
    if not production:
        return
    secret = settings.jwt_secret.strip()
    if secret == "dev-jwt-secret-change-me" or len(secret.encode("utf-8")) < 32:
        raise RuntimeError("Production JWT_SECRET must be at least 32 bytes and non-default")


def is_production_runtime() -> bool:
    return os.getenv("APP_ENV", "").lower() == "production" or bool(
        os.getenv("RENDER_SERVICE_ID")
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
