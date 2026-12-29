'''Prints README-ready metrics from TimescaleDB for the last N minutes.'''
import argparse
from contextlib import closing

import psycopg2

from common import Config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--minutes', type=int, default=5)
    ap.add_argument('--machines', type=int, required=True)
    ap.add_argument('--on-time-sec', type=int, default=20,
                    help='readings older than this at ingest count as late')
    args = ap.parse_args()

    c = Config()
    iv = f'{args.minutes} minutes'
    with closing(psycopg2.connect(host=c.db_host, port=c.db_port, user=c.db_user,
                                  password=c.db_password, dbname=c.db_name)) as conn, \
            conn, conn.cursor() as cur:
        cur.execute('''SELECT coalesce(sum(records),0),
                              extract(epoch FROM max(batch_time) - min(batch_time))
                       FROM pipeline_health
                       WHERE source='valid' AND batch_time > now() - %s::interval''', (iv,))
        valid, span = cur.fetchone()
        throughput = float(valid) / float(span) if span else 0.0

        cur.execute('''SELECT coalesce(sum(records),0) FROM pipeline_health
                       WHERE source='dead_letter' AND batch_time > now() - %s::interval''', (iv,))
        dead = cur.fetchone()[0]

        cur.execute('''SELECT
              percentile_cont(0.5)  WITHIN GROUP (ORDER BY lat),
              percentile_cont(0.95) WITHIN GROUP (ORDER BY lat)
            FROM (SELECT extract(epoch FROM ingest_time - event_time) AS lat
                  FROM sensor_readings
                  WHERE ingest_time > now() - %s::interval) s
            WHERE lat < %s''', (iv, args.on_time_sec))
        p50, p95 = cur.fetchone()

        cur.execute('''SELECT count(*) FROM (
              SELECT 1 FROM sensor_readings
              GROUP BY machine_id, sensor_type, event_time HAVING count(*) > 1) d''')
        dupes = cur.fetchone()[0]

        cur.execute('''SELECT reason, count(*) FROM anomalies
                       WHERE event_time > now() - %s::interval GROUP BY reason''', (iv,))
        anomalies = dict(cur.fetchall())

    fmt = lambda v: 'n/a' if v is None else f'{v:.2f}'
    print(f'| {args.machines} | {throughput:,.0f} | {fmt(p50)} s | {fmt(p95)} s | '
          f'{int(dead):,} | {dupes} |')
    print(f'\nValid records: {int(valid):,} over {fmt(span)} s window')
    print(f'Anomalies: {anomalies}')


if __name__ == '__main__':
    main()
