import json, logging, random, time
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer
from common import Config

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("simulator")

BASE = {"temperature": 70.0, "vibration": 5.0, "pressure": 100.0}
NOISE = {"temperature": 1.0, "vibration": 0.3, "pressure": 2.0}
SPIKE = {"temperature": 60.0, "vibration": 40.0, "pressure": 250.0}


class Machine:
    def __init__(self, idx: int):
        self.id = f"M{idx:04d}"
        self.drift = {s: 0.0 for s in BASE}

    def reading(self, sensor: str) -> float:
        self.drift[sensor] += random.gauss(0, 0.01)
        v = BASE[sensor] + self.drift[sensor] + random.gauss(0, NOISE[sensor])
        if random.random() < 0.002:
            v += SPIKE[sensor]
        return round(v, 3)


def make_message(m: Machine, sensor: str) -> str:
    now = datetime.now(timezone.utc)
    r = random.random()
    if r < 0.02:  # late event: 30s-90s old
        now -= timedelta(seconds=random.randint(30, 90))
    rec = {"machine_id": m.id, "sensor_type": sensor,
           "value": m.reading(sensor), "event_time": now.isoformat()}
    if 0.02 <= r < 0.03:
        rec.pop(random.choice(["machine_id", "value", "event_time"]))
    elif 0.03 <= r < 0.04:
        rec["value"] = 99999
    elif 0.04 <= r < 0.045:
        return "{not valid json"
    return json.dumps(rec)


def main() -> None:
    cfg = Config()
    p = Producer({"bootstrap.servers": cfg.bootstrap, "linger.ms": 50})
    machines = [Machine(i) for i in range(cfg.num_machines)]
    sensors = list(BASE)
    sent = 0
    while True:
        t0 = time.time()
        for m in machines:
            s = random.choice(sensors)
            p.produce(cfg.topic_raw, key=m.id, value=make_message(m, s))
            sent += 1
        p.poll(0)
        if sent % (cfg.num_machines * 10) == 0:
            log.info("sent %d messages", sent)
        time.sleep(max(0, 1 - (time.time() - t0)))


if __name__ == "__main__":
    main()
