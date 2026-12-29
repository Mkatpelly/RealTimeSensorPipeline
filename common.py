'''Shared config and pure business logic (unit-tested).'''
import math
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

LIMITS: dict[str, tuple[float, float]] = {
    'temperature': (-50.0, 250.0),
    'vibration': (0.0, 100.0),
    'pressure': (0.0, 500.0),
}

THRESHOLDS: dict[str, float] = {
    'temperature': 120.0,
    'vibration': 40.0,
    'pressure': 300.0,
}

ZSCORE_LIMIT = 3.0
REQUIRED_FIELDS = ('machine_id', 'sensor_type', 'value', 'event_time')


@dataclass(frozen=True)
class Config:
    bootstrap: str = os.getenv('KAFKA_BOOTSTRAP', 'localhost:29092')
    topic_raw: str = os.getenv('TOPIC_RAW', 'sensor.raw')
    topic_dlq: str = os.getenv('TOPIC_DLQ', 'sensor.deadletter')
    db_host: str = os.getenv('DB_HOST', 'localhost')
    db_port: int = int(os.getenv('DB_PORT', '5432'))
    db_user: str = os.getenv('DB_USER', 'sensor')
    db_password: str = os.getenv('DB_PASSWORD', '')
    db_name: str = os.getenv('DB_NAME', 'sensors')
    checkpoint_dir: str = os.getenv('CHECKPOINT_DIR', 'checkpoints')


def is_valid_reading(rec: dict) -> bool:
    '''True if all fields exist, sensor type is known, and value is in range.'''
    if any(rec.get(k) is None for k in REQUIRED_FIELDS):
        return False
    limits = LIMITS.get(rec['sensor_type'])
    if limits is None:
        return False
    try:
        v = float(rec['value'])
    except (TypeError, ValueError):
        return False
    return not math.isnan(v) and limits[0] <= v <= limits[1]


def zscore(value: float, mean: float, std: float) -> float:
    return 0.0 if std <= 0 else abs(value - mean) / std


def is_anomaly(sensor_type: str, value: float, mean: float, std: float) -> bool:
    '''Threshold breach or |z| above limit.'''
    over = value > THRESHOLDS.get(sensor_type, float('inf'))
    return over or zscore(value, mean, std) > ZSCORE_LIMIT
