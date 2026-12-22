"""One place for every setting. Values come from environment variables or the .env file."""

from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"

    # OpenSky: leave the two credentials empty for anonymous access.
    opensky_client_id: str = ""
    opensky_client_secret: SecretStr = SecretStr("")
    poll_seconds: int = 0  # 0 = as often as the daily credits allow

    neo4j_uri: str = "bolt://localhost:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: SecretStr = SecretStr("")  # no default password in the code
    event_retention_hours: float = 2

    # Traffic windows: 10 minutes each, predict 6 windows (1 hour) ahead.
    window_seconds: int = 600
    horizon_windows: int = 6

    # Federated learning
    min_train_samples: int = 50
    round_seconds: float = 60  # pause between two rounds
    round_timeout_seconds: float = 120  # how long to wait for a slow client
    quorum: int = 2  # smallest number of clients accepted after the timeout

    data_dir: Path = Path("data/clients")
    results_path: Path = Path("results/evaluation.json")


settings = Settings()
