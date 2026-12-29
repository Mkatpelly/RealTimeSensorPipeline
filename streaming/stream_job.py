'''Kafka -> Spark Structured Streaming -> TimescaleDB, with dead-letter routing.'''
import logging
from contextlib import closing
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from common import LIMITS, ZSCORE_LIMIT, THRESHOLDS, Config

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('stream')
cfg = Config()

KAFKA_PKG = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1'
SCHEMA = T.StructType([
    T.StructField('machine_id', T.StringType()),
    T.StructField('sensor_type', T.StringType()),
    T.StructField('value', T.DoubleType()),
    T.StructField('event_time', T.StringType()),
])


def get_conn():
    return psycopg2.connect(host=cfg.db_host, port=cfg.db_port, user=cfg.db_user,
                            password=cfg.db_password, dbname=cfg.db_name)


def build_streams(spark: SparkSession):
    raw = (spark.readStream.format('kafka')
           .option('kafka.bootstrap.servers', cfg.bootstrap)
           .option('subscribe', cfg.topic_raw)
           .option('startingOffsets', 'earliest')
           .option('failOnDataLoss', 'false')
           .load()
           .selectExpr('CAST(value AS STRING) AS json'))

    parsed = (raw.withColumn('r', F.from_json('json', SCHEMA))
              .select('json', 'r.*')
              .withColumn('ts', F.to_timestamp('event_time')))

    in_range = F.lit(False)
    for sensor, (lo, hi) in LIMITS.items():
        in_range = in_range | ((F.col('sensor_type') == sensor)
                               & F.col('value').between(lo, hi))

    valid_cond = (F.col('machine_id').isNotNull() & F.col('sensor_type').isNotNull()
                  & F.col('value').isNotNull() & ~F.isnan('value')
                  & F.col('ts').isNotNull() & in_range)
    checked = parsed.withColumn('valid', valid_cond)

    good = checked.filter('valid').select('machine_id', 'sensor_type', 'value', 'ts')
    bad = (checked.filter(~F.col('valid'))
           .select(F.to_json(F.struct(
               F.col('json').alias('raw'),
               F.current_timestamp().alias('rejected_at'))).alias('value')))

    agg = (good.withWatermark('ts', '2 minutes')
           .groupBy(F.window('ts', '1 minute'), 'machine_id', 'sensor_type')
           .agg(F.avg('value').alias('avg'), F.min('value').alias('min'),
                F.max('value').alias('max'), F.count('*').alias('cnt')))
    return good, bad, agg


def write_readings_and_anomalies(df: DataFrame, batch_id: int) -> None:
    '''Idempotent: PK + ON CONFLICT DO NOTHING; anomalies computed only for this batch.'''
    rows = [(r.machine_id, r.sensor_type, r.value, r.ts) for r in df.collect()]
    if not rows:
        return
    now = datetime.now(timezone.utc)
    latencies = [(now - (r[3] if r[3].tzinfo else r[3].replace(tzinfo=timezone.utc))
                  ).total_seconds() for r in rows]
    with closing(get_conn()) as conn, conn, conn.cursor() as cur:
        cur.execute('''CREATE TEMP TABLE b (machine_id text, sensor_type text,
                       value double precision, event_time timestamptz) ON COMMIT DROP''')
        execute_values(cur, 'INSERT INTO b VALUES %s', rows, page_size=2000)
        cur.execute('''INSERT INTO sensor_readings (machine_id, sensor_type, value, event_time)
                       SELECT machine_id, sensor_type, value, event_time FROM b
                       ON CONFLICT DO NOTHING''')
        cur.execute('''
            INSERT INTO anomalies (machine_id, sensor_type, event_time, value, reason)
            SELECT b.machine_id, b.sensor_type, b.event_time, b.value, 'zscore'
            FROM b
            JOIN LATERAL (
              SELECT avg(h.value) AS a, stddev_samp(h.value) AS s, count(*) AS n
              FROM sensor_readings h
              WHERE h.machine_id = b.machine_id AND h.sensor_type = b.sensor_type
                AND h.event_time < b.event_time
                AND h.event_time >= b.event_time - interval '10 minutes'
            ) st ON st.n >= 30 AND st.s > 0
            WHERE abs(b.value - st.a) / st.s > %s
            ON CONFLICT DO NOTHING''', (ZSCORE_LIMIT,))
        cur.execute('''
            INSERT INTO anomalies (machine_id, sensor_type, event_time, value, reason)
            SELECT machine_id, sensor_type, event_time, value, 'threshold' FROM b
            WHERE (sensor_type = 'temperature' AND value > %s)
               OR (sensor_type = 'vibration'   AND value > %s)
               OR (sensor_type = 'pressure'    AND value > %s)
            ON CONFLICT DO NOTHING''',
                    (THRESHOLDS['temperature'], THRESHOLDS['vibration'],
                     THRESHOLDS['pressure']))
        cur.execute('''INSERT INTO pipeline_health (source, records, avg_latency_sec)
                       VALUES ('valid', %s, %s)''',
                    (len(rows), sum(latencies) / len(latencies)))
    log.info('batch %d: %d readings', batch_id, len(rows))


def write_metrics(df: DataFrame, batch_id: int) -> None:
    rows = [(r.machine_id, r.sensor_type, r.window.start, r.avg, r.min, r.max, r.cnt)
            for r in df.collect()]
    if not rows:
        return
    with closing(get_conn()) as conn, conn, conn.cursor() as cur:
        execute_values(cur, '''
            INSERT INTO sensor_metrics_1m
              (machine_id, sensor_type, window_start, avg_value, min_value, max_value, cnt)
            VALUES %s
            ON CONFLICT (machine_id, sensor_type, window_start) DO UPDATE SET
              avg_value = EXCLUDED.avg_value, min_value = EXCLUDED.min_value,
              max_value = EXCLUDED.max_value, cnt = EXCLUDED.cnt''', rows, page_size=2000)


def record_dead_letters(df: DataFrame, batch_id: int) -> None:
    n = df.count()
    if n:
        with closing(get_conn()) as conn, conn, conn.cursor() as cur:
            cur.execute("INSERT INTO pipeline_health (source, records) VALUES ('dead_letter', %s)",
                        (n,))


def main() -> None:
    spark = (SparkSession.builder.appName('sensor-stream')
             .config('spark.jars.packages', KAFKA_PKG)
             .config('spark.sql.shuffle.partitions', '8')
             .config('spark.sql.session.timeZone', 'UTC')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    ck = cfg.checkpoint_dir
    good, bad, agg = build_streams(spark)

    good.writeStream.foreachBatch(write_readings_and_anomalies) \
        .option('checkpointLocation', f'{ck}/readings').start()
    agg.writeStream.outputMode('update').foreachBatch(write_metrics) \
        .option('checkpointLocation', f'{ck}/metrics').start()
    bad.writeStream.format('kafka') \
        .option('kafka.bootstrap.servers', cfg.bootstrap) \
        .option('topic', cfg.topic_dlq) \
        .option('checkpointLocation', f'{ck}/dlq').start()
    bad.writeStream.foreachBatch(record_dead_letters) \
        .option('checkpointLocation', f'{ck}/dlq_count').start()

    spark.streams.awaitAnyTermination()


if __name__ == '__main__':
    main()
