# wiki-recent-change-nifi-postgres

Wikipedia recent changes ingestion with Apache NiFi in the middle:

`Wikimedia API -> fetcher app -> NiFi -> PostgreSQL`

## What this contains

- `docker-compose.yml`
  - `postgres` (`postgres:18-alpine`)
  - `nifi` (`apache/nifi:2.8.0` + PostgreSQL JDBC `42.7.10`)
  - `nifi-bootstrap` (idempotent NiFi flow reconciliation)
  - `app` (polls Wikimedia and sends JSON records to NiFi)
- `app/main.py`
  - Incremental polling with persisted cursor (`last_rcid`)
  - Structured JSON record output (no raw SQL generation in app)
  - Retry-enabled HTTP client and graceful shutdown handling
- `nifi/bootstrap/`
  - `main.py`: bootstrap entrypoint
  - `nifi_client.py`: reusable NiFi API client
  - `flow_reconciler.py`: modular flow reconciliation logic
- `sql/init.sql`: sink table/indexes

## Architecture

### Component responsibilities

- `app` (`app/main.py`)
  - Polls `recentchanges` endpoint.
  - Fetches only records newer than saved cursor (`last_rcid`).
  - Sends JSON array payloads to NiFi ListenHTTP endpoint.
- `nifi-bootstrap` (`nifi/bootstrap/main.py`)
  - Authenticates to NiFi REST API.
  - Reconciles controller services and processors idempotently.
  - Migrates/removes legacy SQL-based processors if found.
- `nifi`
  - `ListenHTTP` receives record batches.
  - `PutDatabaseRecord` upserts rows into PostgreSQL.
- `postgres`
  - Stores final records in `wiki_recent_changes`.

### Postgres target database/table

- Database name: value of `POSTGRES_DB` in `.env` (default example: `wiki`).
- Table name: value of `TARGET_TABLE_NAME` in `.env` (default example: `wiki_recent_changes`).
- Effective default path: `wiki.wiki_recent_changes`.

### Software architecture diagram

```mermaid
flowchart LR
  WM["Wikimedia API<br/>/w/api.php?list=recentchanges"]

  subgraph STACK["Docker Compose Stack"]
    APP["Fetcher Worker<br/>app/main.py"]
    BOOT["NiFi Bootstrap<br/>nifi/bootstrap/main.py"]
    NIFI["Apache NiFi<br/>ListenHTTP -> PutDatabaseRecord"]
    PG["PostgreSQL<br/>wiki_recent_changes"]
  end

  WM -->|JSON recent changes| APP
  APP -->|HTTP application/json<br/>record array| NIFI
  BOOT -->|NiFi REST API| NIFI
  NIFI -->|JDBC UPSERT| PG
```

### Runtime sequence

1. `postgres` and `nifi` start.
2. `nifi-bootstrap` waits for NiFi API, then reconciles flow.
3. `app` starts only after bootstrap success.
4. `app` polls Wikimedia and sends only new records.
5. NiFi writes to Postgres with UPSERT keys (`rcid`).

## Quick start

1. Create env file:
   ```bash
   cp .env.example .env
   ```
2. Set strong credentials in `.env`:
   - `POSTGRES_PASSWORD`
   - `NIFI_ADMIN_PASSWORD`
3. Start stack:
   ```bash
   docker compose up --build
   ```
4. Open NiFi UI:
   - `https://localhost:8443/nifi`
5. Optional DB UI:
   ```bash
   docker compose --profile tools up -d adminer
   ```

## Verify

Check row count:

```bash
PGUSER=$(grep '^POSTGRES_USER=' .env | cut -d= -f2-)
PGDB=$(grep '^POSTGRES_DB=' .env | cut -d= -f2-)
docker exec wiki-postgres psql -U "$PGUSER" -d "$PGDB" -c \
"SELECT COUNT(*) AS row_count FROM wiki_recent_changes;"
```

Check worker logs:

```bash
docker logs --tail 100 wiki-recent-change-worker
```

Check bootstrap logs:

```bash
docker logs --tail 200 wiki-nifi-bootstrap
```

Check NiFi processor states:

```bash
NIFI_USER=$(grep '^NIFI_ADMIN_USERNAME=' .env | cut -d= -f2-)
NIFI_PASS=$(grep '^NIFI_ADMIN_PASSWORD=' .env | cut -d= -f2-)
TOKEN=$(curl -ks -d "username=$NIFI_USER&password=$NIFI_PASS" \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  https://localhost:8443/nifi-api/access/token)
curl -ks -H "Authorization: Bearer $TOKEN" \
  https://localhost:8443/nifi-api/flow/process-groups/root | \
  jq -r '.processGroupFlow.flow.processors[] | "\(.component.name):\(.component.state):\(.status.runStatus)"'
```

## Tests

Run unit tests:

```bash
python -m unittest discover -s tests -v
```

## Configuration

Set values in `.env`:

- Postgres: `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_HOST`, `POSTGRES_PORT`
- NiFi: `NIFI_ADMIN_USERNAME`, `NIFI_ADMIN_PASSWORD`, `NIFI_VERIFY_TLS`, `NIFI_API_URL`
- NiFi ingest: `NIFI_LISTEN_PORT`, `NIFI_BASE_PATH`, `NIFI_INGEST_URL`
- Target write: `TARGET_TABLE_NAME`, `TARGET_UPSERT_KEYS`
- Fetcher: `WIKI_LANG`, `POLL_INTERVAL_SECONDS`, `RECENT_CHANGES_LIMIT`, `MAX_PAGES_PER_POLL`, `STATE_FILE_PATH`, `WIKIMEDIA_USER_AGENT`, `RUN_ONCE`

## Refactoring highlights

- SQL generation removed from app; app now sends records.
- Bootstrap split into modular files (`nifi_client`, `flow_reconciler`, `main`).
- Connection reconciliation is explicit and idempotent.
- Shared retry/backoff strategy for HTTP clients.
- Worker now supports graceful SIGTERM/SIGINT shutdown.
- Secrets removed from insecure compose defaults.
