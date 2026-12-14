import logging
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F, types as T
from common import Config, LIMITS

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("stream")
cfg = Config()
PKGS = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
SCHEMA = T.StructType([
    T.StructField("machine_id", T.StringType()),
    T.StructField("sensor_type", T.StringType()),
    T.StructField("value", T.DoubleType()),
    T.StructField("event_time", T.StringType()),
])



spark = (SparkSession.builder.appName("sensor-stream")
         .config("spark.jars.packages", PKGS)
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       
       .option("kafka.bootstrap.servers", cfg.bootstrap)
       
       .option("subscribe", cfg.topic_raw)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load()
       .selectExpr("CAST(value AS STRING) AS json"))

parsed = raw.withColumn("r", F.from_json("json", SCHEMA)).select("json", "r.*") \
    .withColumn("ts", F.to_timestamp("event_time"))

limit_expr = F.lit(False)
for s, (lo, hi) in LIMITS.items():
    limit_expr = limit_expr | ((F.col("sensor_type") == s) &
                               F.col("value").between(lo, hi))

is_valid = (F.col("machine_id").isNotNull() & F.col("sensor_type").isNotNull()
            & F.col("value").isNotNull() & F.col("ts").isNotNull()
            & ~F.isnan("value") & limit_expr)
checked = parsed.withColumn("valid", is_valid)

good = checked.filter("valid").select("machine_id", "sensor_type", "value", "ts")
bad = checked.filter(~F.col("valid"))


def conn():
    return psycopg2.connect(host=cfg.db_host, port=cfg.db_port, user=cfg.db_user,
                            password=cfg.db_password, dbname=cfg.db_name)


def write_raw_and_anomalies(df, batch_id: int) -> None:
    rows = [(r.machine_id, r.sensor_type, r.value, r.ts) for r in df.collect()]
    if not rows:
        return
    with conn() as c, c.cursor() as cur:
        execute_values(cur, """
            INSERT INTO sensor_readings (machine_id, sensor_type, value, event_time)
            VALUES %s ON CONFLICT DO NOTHING""", rows)
        cur.execute("""
            INSERT INTO anomalies (machine_id, sensor_type, event_time, value, reason)
            SELECT n.machine_id, n.sensor_type, n.event_time, n.value, 'zscore>3'
            FROM sensor_readings n
            JOIN LATERAL (
              SELECT avg(value) a, stddev(value) s FROM sensor_readings h
              WHERE h.machine_id=n.machine_id AND h.sensor_type=n.sensor_type
                AND h.event_time < n.event_time
                AND h.event_time > n.event_time - interval '10 minutes'
            ) st ON st.s > 0
            WHERE n.ingest_time > now() - interval '2 minutes'
              AND abs(n.value - st.a) / st.s > 3
            ON CONFLICT DO NOTHING""")
        cur.execute("""
            INSERT INTO anomalies
            SELECT machine_id, sensor_type, event_time, value, 'threshold'
            FROM sensor_readings
            WHERE ingest_time > now() - interval '2 minutes'
              AND ((sensor_type='temperature' AND value>120)
                OR (sensor_type='vibration' AND value>40)
                OR (sensor_type='pressure' AND value>300))
            ON CONFLICT DO NOTHING""")
        cur.execute("""
            INSERT INTO pipeline_health
            SELECT now(), %s, 0, avg(extract(epoch FROM (now()-ts)))
            FROM unnest(%s::timestamptz[]) ts
            ON CONFLICT DO NOTHING""", (len(rows), [r[3] for r in rows]))
    log.info("batch %d: %d raw rows", batch_id, len(rows))


def write_metrics(df, batch_id: int) -> None:
    rows = [(r.machine_id, r.sensor_type, r.window.start, r.avg, r.min, r.max, r.cnt)
            for r in df.collect()]
    if not rows:
        return
    with conn() as c, c.cursor() as cur:
        execute_values(cur, """
            INSERT INTO sensor_metrics_1m VALUES %s
            ON CONFLICT (machine_id, sensor_type, window_start) DO UPDATE SET
              avg_value=EXCLUDED.avg_value, min_value=EXCLUDED.min_value,
              max_value=EXCLUDED.max_value, cnt=EXCLUDED.cnt""", rows)


def count_dlq(df, batch_id: int) -> None:
    n = df.count()
    if n:
        with conn() as c, c.cursor() as cur:
            cur.execute("""INSERT INTO pipeline_health
                           VALUES (now(), 0, %s, NULL)
                           ON CONFLICT DO NOTHING""", (n,))


agg = (good.withWatermark("ts", "2 minutes")
       .groupBy(F.window("ts", "1 minute"), "machine_id", "sensor_type")
       .agg(F.avg("value").alias("avg"), F.min("value").alias("min"),
            F.max("value").alias("max"), F.count("*").alias("cnt")))

q1 = (good.writeStream.foreachBatch(write_raw_and_anomalies)
      .option("checkpointLocation", "checkpoints/raw").start())
q2 = (agg.writeStream.outputMode("update").foreachBatch(write_metrics)
      .option("checkpointLocation", "checkpoints/metrics").start())
q3 = (bad.select(F.col("json").alias("value"))
      .writeStream.format("kafka")
      .option("kafka.bootstrap.servers", cfg.bootstrap)
      .option("topic", cfg.topic_dlq)
      .option("checkpointLocation", "checkpoints/dlq").start())
q4 = (bad.writeStream.foreachBatch(count_dlq)
      .option("checkpointLocation", "checkpoints/dlqcount").start())

spark.streams.awaitAnyTermination()
