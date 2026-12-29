'''Simulates factory machines publishing temperature/vibration/pressure to Kafka.'''
import argparse
import json
import logging
import random
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from common import Config

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('simulator')

BASE = {'temperature': 70.0, 'vibration': 5.0, 'pressure': 100.0}
NOISE = {'temperature': 1.0, 'vibration': 0.3, 'pressure': 2.0}
SPIKE = {'temperature': 60.0, 'vibration': 40.0, 'pressure': 250.0}

# Lateness and faults are drawn independently.
P_VERY_LATE = 0.005   # 3-5 minutes old: beyond the 2-minute watermark
P_LATE = 0.02         # 30-90 seconds old: within the watermark
P_MISSING, P_BAD_VALUE, P_BAD_JSON = 0.01, 0.01, 0.005
P_SPIKE = 0.002


class Machine:
    def __init__(self, idx: int) -> None:
        self.id = f'M{idx:04d}'
        self.drift = {s: 0.0 for s in BASE}

    def reading(self, sensor: str) -> float:
        self.drift[sensor] += random.gauss(0, 0.01)
        value = BASE[sensor] + self.drift[sensor] + random.gauss(0, NOISE[sensor])
        if random.random() < P_SPIKE:
            value += SPIKE[sensor]
        return round(value, 3)


def make_message(machine: Machine, sensor: str) -> str:
    '''Build one JSON message, occasionally late or malformed on purpose.'''
    ts = datetime.now(timezone.utc)
    lateness = random.random()
    if lateness < P_VERY_LATE:
        ts -= timedelta(seconds=random.randint(180, 300))
    elif lateness < P_VERY_LATE + P_LATE:
        ts -= timedelta(seconds=random.randint(30, 90))

    rec = {
        'machine_id': machine.id,
        'sensor_type': sensor,
        'value': machine.reading(sensor),
        'event_time': ts.isoformat(),
    }

    fault = random.random()
    if fault < P_MISSING:
        rec.pop(random.choice(['machine_id', 'value', 'event_time']))
    elif fault < P_MISSING + P_BAD_VALUE:
        rec['value'] = 99999
    elif fault < P_MISSING + P_BAD_VALUE + P_BAD_JSON:
        return '{not valid json'
    return json.dumps(rec)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--machines', type=int, default=100)
    ap.add_argument('--duration', type=int, default=0, help='seconds; 0 = forever')
    args = ap.parse_args()

    cfg = Config()
    producer = Producer({'bootstrap.servers': cfg.bootstrap, 'linger.ms': 50,
                         'compression.type': 'lz4'})
    machines = [Machine(i) for i in range(args.machines)]
    start, sent = time.time(), 0
    log.info('Starting: %d machines x %d sensors per second', args.machines, len(BASE))

    while args.duration == 0 or time.time() - start < args.duration:
        tick = time.time()
        for m in machines:
            for sensor in BASE:
                producer.produce(cfg.topic_raw, key=m.id, value=make_message(m, sensor))
                sent += 1
            producer.poll(0)
        elapsed = time.time() - tick
        if elapsed > 1:
            log.warning('Producer falling behind: tick took %.2fs', elapsed)
        if sent % (args.machines * len(BASE) * 10) == 0:
            log.info('sent %d messages', sent)
        time.sleep(max(0.0, 1 - elapsed))
    producer.flush()
    log.info('done: %d messages sent', sent)


if __name__ == '__main__':
    main()
