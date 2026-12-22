
import json
from datetime import datetime

from common import is_anomaly, is_valid_reading, zscore
from producer.sensor_simulator import Machine, make_message

GOOD = {"machine_id": "M1", "sensor_type": "temperature",
        "value": 70.0, "event_time": "2026-12-14T10:00:00+00:00"}


def test_valid_reading():
    assert is_valid_reading(GOOD)


def test_missing_field_rejected():
    for key in ("machine_id", "value", "event_time"):
        assert not is_valid_reading({k: v for k, v in GOOD.items() if k != key})


def test_out_of_range_rejected():
    assert not is_valid_reading({**GOOD, "value": 99999})
    assert not is_valid_reading({**GOOD, "value": float("nan")})


def test_unknown_sensor_and_non_numeric_rejected():
    assert not is_valid_reading({**GOOD, "sensor_type": "humidity"})
    assert not is_valid_reading({**GOOD, "value": "abc"})


def test_zscore():
    assert zscore(10, 0, 2) == 5
    assert zscore(10, 0, 0) == 0


def test_anomaly_rules():
    assert is_anomaly("temperature", 70.5, 70.0, 1.0) is False
    assert is_anomaly("temperature", 75.0, 70.0, 1.0) is True   # z = 5
    assert is_anomaly("temperature", 130.0, 130.0, 0.0) is True  # threshold


def test_simulator_output_format():
    m = Machine(1)
    parsed = 0
    for _ in range(500):
        try:
            rec = json.loads(make_message(m, "pressure"))
        except json.JSONDecodeError:
            continue
        parsed += 1
        assert isinstance(rec, dict)
        if "event_time" in rec:
            datetime.fromisoformat(rec["event_time"])
    assert parsed > 400
