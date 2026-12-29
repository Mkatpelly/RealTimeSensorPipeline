# Reliability test: restart without duplicates or data loss

Status: not yet run. Results will be added here.

## Method

1. Run the producer and Spark job for about 3 minutes.
2. Record the row count: `SELECT count(*) FROM sensor_readings;`
3. Kill the Spark job (`kill -9`) while the producer keeps running.
4. Wait 30 seconds, then restart `make stream`.
5. Stop the producer, wait 30 seconds, and record the final row count.
6. Check for duplicates:

```sql
SELECT machine_id, sensor_type, event_time, count(*)
FROM sensor_readings
GROUP BY 1, 2, 3
HAVING count(*) > 1;
```

7. Compare valid readings stored plus dead letters against the total the producer reports as sent.

## Results

| Check | Result |
|---|---|
| Rows before kill | pending |
| Rows after recovery | pending |
| Duplicate rows | pending |
| Valid + dead letters vs. produced | pending |
| Time to resume processing | pending |

## Why it works

Spark checkpoints record the Kafka offsets and state already processed. After a restart, any batch that was in flight is replayed. The primary key on `(machine_id, sensor_type, event_time)` and `ON CONFLICT DO NOTHING` writes make a replay harmless, so the end result is effectively exactly-once.
