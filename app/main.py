"""Wikipedia recent changes fetcher.

This worker polls the Wikimedia API, transforms changes into structured records,
and sends those records to NiFi as JSON. NiFi then performs database writes.
"""

from __future__ import annotations

import json
import logging
import os
import signal
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

STATE_VERSION = 1


@dataclass(frozen=True)
class WorkerConfig:
    """Runtime configuration for the fetcher worker."""

    wiki_lang: str
    poll_interval_seconds: int
    recent_changes_limit: int
    max_pages_per_poll: int
    run_once: bool
    wikimedia_user_agent: str
    nifi_ingest_url: str
    state_file_path: Path


def env(name: str, default: str | None = None) -> str:
    """Read an environment variable and fail fast when required values are missing."""
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def env_bool(name: str, default: bool = False) -> bool:
    """Parse common truthy string values from environment variables."""
    value = os.getenv(name)
    if value is None:
        return default
    return value.lower() in {"1", "true", "yes", "y", "on"}


def load_config() -> WorkerConfig:
    """Load worker configuration from environment variables."""
    return WorkerConfig(
        wiki_lang=env("WIKI_LANG", "en"),
        poll_interval_seconds=int(env("POLL_INTERVAL_SECONDS", "30")),
        recent_changes_limit=int(env("RECENT_CHANGES_LIMIT", "50")),
        max_pages_per_poll=int(env("MAX_PAGES_PER_POLL", "10")),
        run_once=env_bool("RUN_ONCE", default=False),
        wikimedia_user_agent=env(
            "WIKIMEDIA_USER_AGENT", "wiki-recent-change-worker/0.3 (local dev)"
        ),
        nifi_ingest_url=env(
            "NIFI_INGEST_URL", "http://nifi:9080/wiki-recent-changes"
        ),
        state_file_path=Path(
            env("STATE_FILE_PATH", "/tmp/wiki-recent-change-fetcher-state.json")
        ),
    )


def build_http_session() -> requests.Session:
    """Create a shared HTTP session with retry/backoff defaults."""
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "POST"),
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def parse_rcid(change: dict[str, Any]) -> int | None:
    """Extract and normalize rcid from a Wikimedia change record."""
    raw = change.get("rcid")
    if raw is None:
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def fetch_recent_changes_page(
    session: requests.Session,
    wiki_lang: str,
    limit: int,
    user_agent: str,
    rccontinue: str | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """Fetch one page of recent changes from Wikimedia API."""
    url = f"https://{wiki_lang}.wikipedia.org/w/api.php"
    params: dict[str, str] = {
        "action": "query",
        "format": "json",
        "list": "recentchanges",
        "rclimit": str(limit),
        "rcprop": "title|ids|sizes|flags|user|timestamp|comment",
    }
    if rccontinue:
        params["rccontinue"] = rccontinue

    response = session.get(
        url,
        params=params,
        headers={"User-Agent": user_agent},
        timeout=30,
    )
    response.raise_for_status()

    payload = response.json()
    changes = payload.get("query", {}).get("recentchanges", [])
    next_token = payload.get("continue", {}).get("rccontinue")
    return changes, next_token


def fetch_new_changes(
    session: requests.Session,
    config: WorkerConfig,
    last_rcid: int | None,
) -> tuple[list[dict[str, Any]], int | None]:
    """Fetch only changes newer than the stored rcid cursor."""
    if last_rcid is None:
        # First run: single page pull establishes baseline and writes initial data.
        changes, _ = fetch_recent_changes_page(
            session=session,
            wiki_lang=config.wiki_lang,
            limit=config.recent_changes_limit,
            user_agent=config.wikimedia_user_agent,
        )
        max_seen = max((parse_rcid(item) or 0 for item in changes), default=0)
        return changes, (max_seen if max_seen > 0 else None)

    rccontinue: str | None = None
    pages = 0
    reached_cursor_boundary = False
    collected: list[dict[str, Any]] = []
    max_seen = last_rcid

    while pages < config.max_pages_per_poll:
        pages += 1
        batch, rccontinue = fetch_recent_changes_page(
            session=session,
            wiki_lang=config.wiki_lang,
            limit=config.recent_changes_limit,
            user_agent=config.wikimedia_user_agent,
            rccontinue=rccontinue,
        )
        if not batch:
            break

        for item in batch:
            rcid = parse_rcid(item)
            if rcid is None:
                continue
            if rcid > max_seen:
                max_seen = rcid
            if rcid > last_rcid:
                collected.append(item)
            else:
                reached_cursor_boundary = True

        if reached_cursor_boundary or rccontinue is None:
            break

    if not reached_cursor_boundary and rccontinue is not None:
        logger.warning(
            "Reached max pages per poll (%s) before cursor boundary; consider increasing "
            "RECENT_CHANGES_LIMIT or MAX_PAGES_PER_POLL",
            config.max_pages_per_poll,
        )

    return collected, max_seen


def map_change_to_record(change: dict[str, Any]) -> dict[str, Any] | None:
    """Map Wikimedia API fields to DB-oriented record fields."""
    rcid = parse_rcid(change)
    title = change.get("title")
    if rcid is None or title is None:
        return None

    return {
        "rcid": rcid,
        "pageid": change.get("pageid"),
        "revid": change.get("revid"),
        "old_revid": change.get("old_revid"),
        "type": change.get("type"),
        "title": title,
        "namespace": change.get("ns"),
        "user_name": change.get("user"),
        "comment": change.get("comment"),
        "change_ts": change.get("timestamp"),
        "oldlen": change.get("oldlen"),
        "newlen": change.get("newlen"),
        "is_bot": "bot" in change,
        "is_minor": "minor" in change,
        # Stored as JSON string for DB portability across record writers.
        "raw": json.dumps(change, ensure_ascii=False, separators=(",", ":")),
    }


def build_records(changes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Build record payload for NiFi PutDatabaseRecord ingestion."""
    records: list[dict[str, Any]] = []
    for change in changes:
        mapped = map_change_to_record(change)
        if mapped is not None:
            records.append(mapped)
    return records


def send_records_to_nifi(
    session: requests.Session,
    records: list[dict[str, Any]],
    ingest_url: str,
    user_agent: str,
):
    """Send records to NiFi ListenHTTP endpoint as JSON array."""
    response = session.post(
        ingest_url,
        json=records,
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": user_agent,
        },
        timeout=30,
    )
    response.raise_for_status()


def load_cursor(path: Path) -> int | None:
    """Load last processed rcid from local state file."""
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        logger.warning("State file %s is invalid JSON; starting without cursor", path)
        return None

    if payload.get("version") != STATE_VERSION:
        logger.warning("State version mismatch in %s; starting without cursor", path)
        return None

    rcid = payload.get("last_rcid")
    if rcid is None:
        return None
    try:
        return int(rcid)
    except (TypeError, ValueError):
        logger.warning("State file %s has invalid rcid; starting without cursor", path)
        return None


def save_cursor(path: Path, rcid: int):
    """Persist last processed rcid for incremental polling."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": STATE_VERSION,
        "last_rcid": rcid,
    }
    path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")


def install_signal_handlers(stop_event: Event):
    """Install handlers for graceful worker shutdown."""

    def _handle_signal(signum: int, _frame: Any):
        logger.info("Received signal %s, stopping worker loop", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)


def main():
    """Run polling loop and hand off structured records to NiFi."""
    config = load_config()
    session = build_http_session()
    stop_event = Event()
    install_signal_handlers(stop_event)
    last_rcid = load_cursor(config.state_file_path)

    logger.info(
        "Starting fetcher wiki_lang=%s poll_interval=%ss limit=%s max_pages_per_poll=%s "
        "nifi_ingest_url=%s run_once=%s cursor=%s",
        config.wiki_lang,
        config.poll_interval_seconds,
        config.recent_changes_limit,
        config.max_pages_per_poll,
        config.nifi_ingest_url,
        config.run_once,
        last_rcid,
    )

    while not stop_event.is_set():
        try:
            new_changes, observed_max_rcid = fetch_new_changes(
                session=session,
                config=config,
                last_rcid=last_rcid,
            )
            records = build_records(new_changes)

            if records:
                send_records_to_nifi(
                    session=session,
                    records=records,
                    ingest_url=config.nifi_ingest_url,
                    user_agent=config.wikimedia_user_agent,
                )
                logger.info(
                    "Fetched %s new changes, sent %s records to NiFi",
                    len(new_changes),
                    len(records),
                )
            else:
                logger.info("Fetched no new changes")

            if observed_max_rcid is not None and observed_max_rcid != last_rcid:
                last_rcid = observed_max_rcid
                save_cursor(config.state_file_path, last_rcid)
        except requests.RequestException as exc:
            logger.exception("Network request failed: %s", exc)
        except Exception as exc:
            logger.exception("Unexpected error: %s", exc)

        if config.run_once:
            logger.info("RUN_ONCE enabled; exiting")
            break

        stop_event.wait(config.poll_interval_seconds)

    logger.info("Fetcher exited")


if __name__ == "__main__":
    main()
