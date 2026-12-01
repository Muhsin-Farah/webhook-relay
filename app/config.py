from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str = "postgresql://relay:relaypass@localhost:5432/webhook_relay"
    db_pool_min_size: int = 2
    db_pool_max_size: int = 10
    worker_poll_interval_sec: float = 1.0
    worker_batch_size: int = 10
    worker_lease_seconds: int = 30
    http_timeout_seconds: float = 10.0

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
