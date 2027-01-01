from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql://postgres:postgres@localhost:5432/payments"
    kafka_bootstrap: str = "localhost:9092"
    relay_batch_size: int = 100
    relay_poll_seconds: float = 0.5
    api_keys: str = ""  # "key:name:role,..."; empty means nobody can call the API


settings = Settings()
