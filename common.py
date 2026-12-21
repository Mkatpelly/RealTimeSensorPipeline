import os
from dataclasses import dataclass
from dotenv import load_dotenv


load_dotenv()
LIMITS = {
    "temperature": (-50.0, 250.0),
    "vibration": (0.0, 100.0),
    "pressure": (0.0, 500.0),
}

THRESHOLDS = {"temperature": 120.0, "vibration": 40.0, "pressure": 300.0}


@dataclass(frozen=True)
class Config:
    bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    
    topic_raw: str = os.getenv("TOPIC_RAW", "sensor.raw")
    
    topic_dlq: str = os.getenv("TOPIC_DLQ", "sensor.deadletter")
    
    db_host: str = os.getenv("DB_HOST", "localhost")
    db_port: int = int(os.getenv("DB_PORT", "5432"))
    db_user: str = os.getenv("DB_USER", "sensor")
    db_password: str = os.getenv("DB_PASSWORD", "")
    db_name: str = os.getenv("DB_NAME", "sensors")
    num_machines: int = int(os.getenv("NUM_MACHINES", "100"))


def is_valid_reading(rec: dict) -> bool:
    """Pure validation logic (unit-testable)."""
    try:
        if not all(rec.get(k) is not None for k in
                   ("machine_id", "sensor_type", "value", "event_time")):
            return False
        lo, hi = LIMITS[rec["sensor_type"]]
        v = float(rec["value"])
        return lo <= v <= hi and v == v  # rejects NaN
    except (KeyError, TypeError, ValueError):
        return False


def zscore(value: float, mean: float, std: float) -> float:
    return 0.0 if std <= 0 else abs(value - mean) / std
