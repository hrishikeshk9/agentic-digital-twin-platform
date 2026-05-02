"""
Inject a progressive bearing wear fault into the turbine-042 Kafka topic.

Usage:
    python simulate_fault.py [--severity 0.0-1.0] [--bootstrap-servers kafka:9092]

Severity 0.0 = normal operation, 1.0 = critical fault.
The simulator runs continuously, ramping severity over RAMP_DURATION_S seconds.
"""
from __future__ import annotations

import argparse
import json
import math
import random
import time

RAMP_DURATION_S = 300  # 5 minutes from normal to full severity


def make_turbine_readings(severity: float, base_rpm: float = 1500.0) -> list[dict]:
    """Generate a set of sensor readings for the given fault severity."""
    t_ms = int(time.time() * 1000)

    # Bearing wear manifests as elevated vibration and temperature
    vibration_normal = 3.2
    vibration_fault = 12.0  # Above trip threshold at severity=1.0
    vibration = vibration_normal + (vibration_fault - vibration_normal) * severity
    vibration += random.gauss(0, 0.2)

    temp_normal = 68.0
    temp_fault = 115.0
    bearing_temp = temp_normal + (temp_fault - temp_normal) * severity
    bearing_temp += random.gauss(0, 1.0)

    # RPM and power slightly reduced as bearing degrades
    rpm = base_rpm * (1 - 0.05 * severity) + random.gauss(0, 5.0)
    power_kw = (rpm / base_rpm) ** 3 * 2500 * 0.95 + random.gauss(0, 10.0)

    return [
        {"sensor_id": "vib_drv_end", "value": round(vibration, 3), "unit": "mm/s"},
        {"sensor_id": "bearing_temp_c", "value": round(bearing_temp, 1), "unit": "degC"},
        {"sensor_id": "rpm", "value": round(rpm, 0), "unit": "rpm"},
        {"sensor_id": "actual_power_kw", "value": round(power_kw, 0), "unit": "kW"},
        {"sensor_id": "lubrication_flow_lpm", "value": round(2.0 - 0.5 * severity, 2), "unit": "L/min"},
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--severity", type=float, default=None,
                        help="Fixed severity (0.0–1.0). If omitted, ramps over time.")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="sensor.turbine-042")
    parser.add_argument("--asset-id", default="turbine-042")
    args = parser.parse_args()

    try:
        from confluent_kafka import Producer
    except ImportError:
        print("confluent-kafka not installed. Install with: pip install 'confluent-kafka[avro]'")
        raise

    producer = Producer({"bootstrap.servers": args.bootstrap_servers})

    start = time.time()
    print(f"Producing to {args.topic} on {args.bootstrap_servers}")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            if args.severity is not None:
                severity = max(0.0, min(1.0, args.severity))
            else:
                elapsed = time.time() - start
                severity = min(1.0, elapsed / RAMP_DURATION_S)

            readings = make_turbine_readings(severity)
            t_ms = int(time.time() * 1000)

            for r in readings:
                payload = json.dumps({
                    "asset_id": args.asset_id,
                    "sensor_id": r["sensor_id"],
                    "timestamp_ms": t_ms,
                    "value": r["value"],
                    "unit": r["unit"],
                    "quality": "good",
                }).encode()
                producer.produce(args.topic, value=payload, key=args.asset_id.encode())

            producer.poll(0)
            print(f"severity={severity:.2f}  vib={readings[0]['value']} mm/s  "
                  f"temp={readings[1]['value']}°C  rpm={readings[2]['value']}", end="\r")
            time.sleep(0.2)  # 5 events/second

    except KeyboardInterrupt:
        print("\nStopping.")
        producer.flush()


if __name__ == "__main__":
    main()
