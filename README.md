# Real-Time Factory Sensor Pipeline

![CI](https://github.com/Mkatpelly/RealTimeSensorPipeline/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

A streaming data pipeline for simulated factory equipment. Machines publish temperature, vibration and pressure readings to Kafka. Spark Structured Streaming validates them, aggregates them in 1-minute event-time windows, flags anomalies, and writes idempotently to TimescaleDB. Grafana shows live sensor values and pipeline health. Invalid records are routed to a dead-letter topic.

## What it demonstrates

- Event-time processing with watermarks and 1-minute tumbling windows
- Validation with a dead-letter topic for malformed, incomplete and out-of-range records
- Idempotent, restart-safe writes to TimescaleDB (primary keys plus upserts)
- Anomaly detection with a z-score rule and fixed per-sensor thresholds
- A provisioned Grafana dashboard covering sensor values, anomalies, throughput, dead letters and latency
- Unit tests and CI on every push

## Architecture

```mermaid
flowchart LR
  A[Python sensor simulator] --> B[Kafka: sensor.raw]
  B --> C[Spark Structured Streaming]
  C -->|valid readings| D[(TimescaleDB)]
  C -->|invalid records| E[Kafka: sensor.deadletter]
  D --> F[Grafana dashboard]
```

## Tech stack

| Component | Role | Version |
|---|---|---|
| Apache Kafka (KRaft, no Zookeeper) | Message broker | 3.7.0 |
| Spark Structured Streaming (PySpark) | Validation, windowing, anomaly detection | 3.5.1 |
| TimescaleDB (PostgreSQL 16) | Time-series storage | 2.32.3 |
| Grafana | Dashboards, provisioned from files | 11.3.0 |
| Python | Simulator, streaming job, tests | 3.11+ |

## Quick start

Requires Docker Desktop, Python 3.11+ and Java 11 or 17 (for PySpark).

```bash
cp .env.example .env              # then change DB_PASSWORD
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
make test                         # unit tests
make up                           # Kafka, TimescaleDB, Grafana
make producer                     # terminal 1: simulate 100 machines
make stream                       # terminal 2: start the Spark job
```

Open Grafana at http://localhost:3000 and select the Factory Sensor Pipeline dashboard. The first Spark run downloads the Kafka connector, and metrics windows appear after about 3 minutes.

Stop everything with `make down`. Add `-v` to `docker compose down` to delete stored data.

## Project layout

```
.
├── docker-compose.yml          Kafka, TimescaleDB, Grafana
├── common.py                   Config, validation and anomaly logic
├── producer/                   Sensor simulator
├── streaming/                  Spark Structured Streaming job
├── db/init.sql                 Tables and hypertables
├── grafana/                    Dashboard JSON and provisioning
├── scripts/collect_metrics.py  Prints benchmark metrics from the database
├── tests/                      pytest suite
├── docs/                       Load-test and reliability-test write-ups
└── .github/workflows/ci.yml    Tests on every push
```

## Data model

| Table | Contents |
|---|---|
| `sensor_readings` | Raw valid readings (hypertable, key: machine, sensor, event time) |
| `sensor_metrics_1m` | 1-minute avg, min, max and count per machine and sensor |
| `anomalies` | Flagged readings with the reason (`zscore` or `threshold`) |
| `pipeline_health` | Per-batch record counts and latency, used by the health panels |

## Design decisions

- **Kafka (KRaft):** decouples producers from processing and allows replay. Messages are keyed by machine so each machine's readings stay ordered within a partition.
- **Event time with a 2-minute watermark:** late events are placed in the correct window while Spark's state stays bounded. Events later than the watermark are dropped from the windowed aggregates by design.
- **Dead-letter topic:** rejected records are kept with the original payload and a timestamp instead of being silently dropped.
- **Idempotent writes:** Spark checkpoints give at-least-once delivery. Primary keys with `ON CONFLICT` writes make replays safe, so a restart cannot create duplicate rows.
- **Anomaly rules:** a reading is flagged when its absolute z-score exceeds 3 against the previous 10 minutes (minimum 30 samples), or when it crosses a fixed threshold for its sensor type. Detection runs only on the current batch, using a temp table.
- **Pure logic in `common.py`:** validation and anomaly functions have no Spark or Kafka dependency, so they are unit-tested without infrastructure.

## Simulated faults

Each machine sends one message per sensor per second. The simulator injects problems a real pipeline must handle. Lateness and faults are drawn independently:

| Behavior | Approx. rate | What it exercises |
|---|---|---|
| Slow drift | Always on | Moving baselines |
| Spikes | 0.2% of readings | Anomaly detection |
| Late events (30-90 s old) | 2% | Event time inside the watermark |
| Very late events (3-5 min old) | 0.5% | Watermark dropping data from aggregates |
| Missing fields | 1% | Validation and dead-letter topic |
| Impossible values | 1% | Range checks |
| Malformed JSON | 0.5% | Parsing failures |

## Testing

- `make test` runs the pytest suite: validation rules, anomaly logic and simulator output format.
- `python -m scripts.collect_metrics --machines 100 --minutes 5` prints throughput, latency percentiles, dead-letter count and duplicate count from the database.
- Method and result tables: [docs/load-test.md](docs/load-test.md) and [docs/reliability-test.md](docs/reliability-test.md).

## Results

Benchmarks and fault-tolerance tests are in progress. This section will report measured results from a local Docker setup.

| Test | Setup | Result |
|---|---|---|
| Throughput | 100 / 500 / 1,000 simulated machines | Pending |
| End-to-end latency (p50 / p95) | Same runs, on-time events only | Pending |
| Dead-letter handling | Injected malformed, missing-field and out-of-range records | Pending |
| Late-data handling | 2-minute watermark, events 30-90 s and 3-5 min late | Pending |
| Restart recovery | Kill Spark mid-stream, restart from checkpoint | Pending |

## Known limitations

- Batch writes use `collect()` on the Spark driver, which will cap throughput at high rates. Moving to JDBC batch writes or `COPY` is the next optimization.
- Single-node Kafka and a single Python producer process; no Schema Registry yet.
- The dead-letter topic is at-least-once, so a restart can produce duplicate dead-letter messages.
- Very late events are excluded from the 1-minute aggregates but still stored as raw readings.
- Runs locally in Docker only; no cloud deployment.

## Roadmap

- [x] Docker Compose stack and database schema
- [x] Sensor simulator with late and malformed events
- [x] Spark job: validation, dead-letter topic, windows, idempotent writes
- [x] Anomaly detection and provisioned Grafana dashboard
- [x] Unit tests and GitHub Actions CI
- [ ] Load test and restart test with measured results
- [ ] Dashboard screenshot
- [ ] Schema Registry, Kubernetes, cloud deployment

## License

MIT. See [LICENSE](LICENSE).
