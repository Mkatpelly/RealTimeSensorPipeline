# Real-Time Factory Sensor Pipeline

![CI](https://github.com/Mkatpelly/RealTimeSensorPipeline/actions/workflows/ci.yml/badge.svg)

A streaming pipeline for simulated factory equipment. Machines publish temperature, vibration and pressure readings to Kafka. Spark Structured Streaming validates them, aggregates them in 1-minute event-time windows, flags anomalies, and writes idempotently to TimescaleDB. Grafana shows live data and pipeline health. Invalid records go to a dead-letter topic.

```mermaid
flowchart LR
  A[Python simulator] --> B[Kafka sensor.raw]
  B --> C[Spark Structured Streaming]
  C -->|valid| D[(TimescaleDB)]
  C -->|invalid| E[Kafka sensor.deadletter]
  D --> F[Grafana]
```

## Quick start

Needs Docker Desktop, Python 3.11+ and Java 11 or 17 (for PySpark).

```bash
cp .env.example .env            # then change DB_PASSWORD
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pytest -q
docker compose up -d
python -m producer.sensor_simulator --machines 100     # terminal 1
python -m streaming.stream_job                         # terminal 2
```

Open Grafana at http://localhost:3000 and select the Factory Sensor Pipeline dashboard.

## Simulated data

Each machine sends one message per sensor per second. The simulator injects slow drift, rare spikes, late events (30-90 seconds old), missing fields, impossible values and malformed JSON, so every handling path gets exercised.

## Design decisions

- **Kafka (KRaft):** decouples producers from processing and allows replay. Messages are keyed by machine.
- **Event time with a 2-minute watermark:** late events land in the right window while state stays bounded.
- **Dead-letter topic:** malformed JSON, missing fields and out-of-range values are rejected explicitly instead of dropped.
- **Idempotent writes:** Spark checkpoints give at-least-once delivery. Primary keys with ON CONFLICT writes make replays safe, so a restart cannot create duplicate rows.
- **Anomalies:** a reading is flagged when |z-score| > 3 against the previous 10 minutes (at least 30 samples) or when it crosses a fixed per-sensor threshold.

## Results

Status: measurements pending. The load test, restart test and dashboard screenshot will be added here.

| Machines | Events/sec | Latency p95 | Notes |
|---|---|---|---|
| 100 | TBD | TBD | |
| 1,000 | TBD | TBD | |

## Roadmap

- [x] Docker Compose stack and database schema
- [x] Sensor simulator with late and malformed events
- [x] Spark job: validation, dead-letter topic, windows, idempotent writes
- [x] Anomaly detection and Grafana dashboard
- [ ] Restart test and load test with measured results
- [ ] Schema Registry, Kubernetes, cloud deployment
