# StreamGuard
Real-time streaming anomaly detection portfolio project.

## Quick start (Windows PowerShell or Linux)
Install Docker Desktop with Compose v2. Extract this folder, open a terminal in it, then run:

```sh
docker compose up --build -d
docker compose logs -f processor
```
Open Streamlit at http://localhost:8501, Grafana at http://localhost:3000 (admin/admin by default), Prometheus at http://localhost:9090. Change default passwords before exposing services. Optional: copy `.env.example` to `.env` and customize. Binance access depends on network and region; the simulator runs independently. No API key is required.

## Architecture
```mermaid
flowchart LR
 A[Binance] --> C[Validation]
 B[IoT simulator] --> C
 C --> D[Redpanda]
 C --> X[Dead letter topic]
 D --> E[Python detector]
 E --> F[PostgreSQL]
 E --> G[Parquet archive]
 E --> H[Prometheus]
 F --> I[Streamlit]
 H --> J[Grafana]
 E --> K[Slack]
```

## Demonstration
The simulator emits three sensor metrics and injects a spike every 41 events. Wait for each metric to accumulate 20 normal observations. Dashboard refreshes every fifteen seconds. Grafana shows throughput, lag, anomaly rate and p95 processing time. Configure SLACK_WEBHOOK in .env to enable best-effort alerts.

## Tests and replay
```sh
docker compose run --rm --no-deps processor python -m pytest -q
docker compose exec processor python -m src.replay
```
Replay preserves IDs by default (database deduplication); use --new-ids to simulate new arrivals. Stop the producer before replaying a large archive. To demonstrate recovery: `docker compose stop processor`, wait 30 seconds, then `docker compose start processor`. Inspect lag and database counts. To increase load, set EVENT_RATE=100 in .env and run `docker compose up -d --force-recreate producer`. Record actual throughput and latency from Grafana; no benchmark is claimed.

## Design decisions and limitations
Single partition and synchronous delivery simplify ordering and recovery, but limit throughput. PostgreSQL primary keys and offset-named atomic Parquet files provide idempotent sinks; this is not transactional exactly-once across systems. Detector state is in memory and resets on restart. Late events are scored against current state but do not update it; no event-time watermark or reordering is implemented. Rolling statistics use the last 60 accepted observations rather than time windows. The River model is experimental and thresholds need calibration. One Parquet file per event is deliberately simple and needs compaction for production. Slack is best effort and not retried. Grafana can be embedded using a configured public URL. Local volumes are not cloud object storage. CI includes unit tests and configuration checks, not Testcontainers integration tests. No demo GIF or measured benchmark is included. Full Docker execution must be verified on your machine.

## Stop
`docker compose down` retains data. `docker compose down -v` permanently removes local volumes.

## Public deployment (Neon + Streamlit + Grafana)
1. Create a Neon database and execute `schema.sql` in its SQL editor. Copy the connection string.
2. Copy `.env.example` to `.env` and set DATABASE_URL to the Neon connection string. For local custom PostgreSQL passwords, set DATABASE_URL explicitly to match. Start Docker with `docker compose up --build -d`.
3. Push the extracted project contents (not the enclosing folder) to a GitHub repository. Never commit `.env` or `.streamlit/secrets.toml`.
4. At https://share.streamlit.io create an app using your repository, main branch, and `dashboard/app.py`. Choose Python 3.11 if offered. In Advanced settings / Secrets set DATABASE_URL to the Neon URL (prefer a read-only database user for dashboards). Deploy and ensure app sharing is public.
5. In Grafana Cloud add a PostgreSQL data source pointing to Neon with TLS required. Import `grafana/cloud-dashboard.json` and select that data source. This dashboard shows event counts, anomalies and late events, not Prometheus infrastructure metrics.
6. If external sharing is supported for your data source, enable it and copy the public URL into Streamlit secrets as GRAFANA_PUBLIC_URL. If embedding is blocked, use the provided link. Only publish non-sensitive data.
7. Test the Streamlit link in a private browser window. Docker must remain running for new events; for 24/7 ingestion deploy the Compose stack on a cloud VPS. Do not expose broker, database or monitoring ports publicly. Cloud free-tier limits and availability vary.

The original local Prometheus dashboard remains available. Cloud Prometheus requires separate remote-write configuration. No cloud accounts are provisioned automatically.
