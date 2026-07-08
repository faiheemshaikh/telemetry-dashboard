# Service Telemetry & Incident Dashboard

A lightweight telemetry collector, written in plain Java, that receives
live metrics from multiple services, automatically raises incidents
when a service breaches a threshold, auto-resolves them when it
recovers, and shows it all on a small live dashboard.

## Why I built this
Platform teams don't just route traffic — they need to know when
something's wrong and be able to see it quickly. This project is about
the observability and incident-response side: turning raw metrics into
"is this service healthy right now, and what changed."

## Architecture
- **MetricsAgent** — simulates a service. Every couple of seconds it
  generates CPU / memory / latency numbers (mostly normal, occasionally
  spiking) and POSTs them to the collector.
- **TelemetryCollector** — the central service:
  - `/ingest` (POST) — receives metrics from agents, keeps a rolling
    history per service.
  - A background thread evaluates the latest reading for each service
    every 2 seconds against fixed thresholds (CPU/memory > 85%,
    latency > 500ms). Crossing a threshold **opens** an incident;
    dropping back below it **auto-resolves** that incident.
  - `/status` (GET) — current health + latest metrics per service, as JSON.
  - `/incidents` (GET) — full incident history (active and resolved), as JSON.
  - `/` (GET) — a small auto-refreshing HTML dashboard built on top of
    `/status` and `/incidents`.

## Concepts demonstrated
- Telemetry ingestion from multiple independent sources
- Threshold-based health evaluation on a scheduled background thread
- Incident lifecycle: open -> active -> auto-resolve
- A simple operational dashboard consuming your own API

## Running it
Requires JDK 11+, no external dependencies.

```bash
cd src
javac *.java -d ../out
cd ../out

java TelemetryCollector &

# simulate two services reporting metrics every 1.5s
java MetricsAgent orders-service http://localhost:7070/ingest 1500 &
java MetricsAgent payments-service http://localhost:7070/ingest 1500 &
```

Then open `http://localhost:7070/` in a browser to watch the dashboard
update live, or query the API directly:
```bash
curl http://localhost:7070/status
curl http://localhost:7070/incidents
```

## Possible extensions (good talking points for interviews)
- Persist metrics to MySQL instead of in-memory history (straightforward
  swap: replace the `Deque<Reading>` writes with a JDBC insert)
- Send real alerts (email/Slack webhook) when an incident opens
- Track incident duration and compute MTTR (mean time to resolve)
- Add percentile-based thresholds (e.g. p95 latency) instead of raw
  instantaneous values
