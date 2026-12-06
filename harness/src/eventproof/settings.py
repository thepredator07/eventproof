"""Where the sandbox is reachable from the host. Matches deploy/docker-compose.yml."""

from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class Settings:
    bootstrap: str = "localhost:29092"
    topic: str = "payments"
    dlq_topic: str = "payments.dlq"
    partitions: int = 6
    app_group: str = "wallet-cg"
    admin_url: str = "http://localhost:18081/admin"
    toxiproxy_url: str = "http://localhost:8474"
    risk_admin_url: str = "http://localhost:18083"  # fault controller only; never an agent tool
    pg_dsn_admin: str = "host=localhost port=55432 dbname=wallet user=postgres password=postgres"
    pg_dsn_oracle: str = "host=localhost port=55432 dbname=wallet user=oracle_ro password=oracle"
    pg_dsn_agent: str = "host=localhost port=55432 dbname=wallet user=agent_ro password=agent"
    compose_file: Path = REPO_ROOT / "deploy" / "docker-compose.yml"
    runs_dir: Path = REPO_ROOT / "runs"
    consumer_service: str = "wallet-consumer"


SETTINGS = Settings()
