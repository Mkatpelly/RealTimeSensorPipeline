# Load test

Status: not yet run. Results will be added here from measured runs.

## Method

1. Start the stack with `make up` and the Spark job with `make stream`.
2. Run the producer at a fixed machine count: `python -m producer.sensor_simulator --machines N`.
3. Wait 2 minutes for warm-up, then run for 5 minutes.
4. While the pipeline is still running, collect metrics: `python -m scripts.collect_metrics --machines N --minutes 5`.
5. Repeat for each machine count, resetting data between runs with `docker compose down -v`.

Latency is ingest time minus event time, measured on on-time readings only. Late events (30-90 s old by design) are excluded.

## Environment

- Hardware: [fill in]
- OS and Docker version: [fill in]
- Spark mode: local

## Results

| Machines | Throughput (records/s) | Latency p50 | Latency p95 | Dead letters | Duplicate rows |
|---|---|---|---|---|---|
| 100 | pending | pending | pending | pending | pending |
| 500 | pending | pending | pending | pending | pending |
| 1,000 | pending | pending | pending | pending | pending |

## Bottleneck analysis

Pending.
