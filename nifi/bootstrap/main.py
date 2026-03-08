"""NiFi bootstrap entrypoint.

Reconciles an idempotent record-based flow:
ListenHTTP -> PutDatabaseRecord -> PostgreSQL.
"""

from __future__ import annotations

import logging
import os

from flow_reconciler import FlowConfig, reconcile_flow, wait_for_nifi
from nifi_client import NifiClient


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def env(name: str, default: str | None = None) -> str:
    """Read required/optional environment variables with strict missing checks."""
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def env_bool(name: str, default: bool = False) -> bool:
    """Parse boolean-like environment variables."""
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.lower() in {"1", "true", "yes", "y", "on"}


def build_flow_config() -> FlowConfig:
    """Create flow configuration from environment variables."""
    jdbc_url = (
        f"jdbc:postgresql://{env('POSTGRES_HOST', 'postgres')}:"
        f"{env('POSTGRES_PORT', '5432')}/{env('POSTGRES_DB', 'wiki')}"
    )
    return FlowConfig(
        listen_port=env("NIFI_LISTEN_PORT", "9080"),
        base_path=env("NIFI_BASE_PATH", "wiki-recent-changes"),
        table_name=env("TARGET_TABLE_NAME", "wiki_recent_changes"),
        upsert_keys=env("TARGET_UPSERT_KEYS", "rcid"),
        jdbc_url=jdbc_url,
        db_user=env("POSTGRES_USER", "wiki"),
        db_password=env("POSTGRES_PASSWORD"),
    )


def main():
    """Authenticate to NiFi and reconcile the target flow."""
    api_url = env("NIFI_API_URL", "https://localhost:8443/nifi-api")
    username = env("NIFI_ADMIN_USERNAME")
    password = env("NIFI_ADMIN_PASSWORD")
    verify_tls = env_bool("NIFI_VERIFY_TLS", default=False)
    timeout_seconds = int(env("BOOTSTRAP_TIMEOUT_SECONDS", "300"))
    flow_config = build_flow_config()

    client = NifiClient(
        api_url=api_url,
        username=username,
        password=password,
        verify_tls=verify_tls,
    )
    wait_for_nifi(client=client, timeout_seconds=timeout_seconds)
    reconcile_flow(client=client, config=flow_config)
    logger.info("NiFi flow bootstrap complete")


if __name__ == "__main__":
    main()
