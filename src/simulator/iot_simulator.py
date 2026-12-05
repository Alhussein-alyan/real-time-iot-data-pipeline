import argparse
import csv
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import yaml
from dotenv import load_dotenv

try:
    from azure.eventhub import EventData, EventHubProducerClient
except ImportError:
    EventData = None
    EventHubProducerClient = None


def setup_logger() -> logging.Logger:
    Path("logs").mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("iot_simulator")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
        file_handler = logging.FileHandler("logs/simulator.log", encoding="utf-8")
        file_handler.setFormatter(fmt)
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(fmt)
        logger.addHandler(file_handler)
        logger.addHandler(stream_handler)
    return logger


def load_config(config_path: str = "config/building_config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def generate_sensor_reading(building: dict, zone: dict, sensor_id: str, anomaly_prob: float) -> dict:
    nr = zone["normal_range"]
    th = zone["thresholds"]

    temp = round(random.uniform(*nr["temperature_c"]), 2)
    humidity = round(random.uniform(*nr["humidity_pct"]), 2)
    co2 = int(random.uniform(*nr["co2_ppm"]))
    power = round(random.uniform(*nr["power_kw"]), 2)
    occupancy = int(random.uniform(*nr["occupancy_count"]))
    hvac_status = "ON" if occupancy > 0 or zone["zone_id"] in ("ZONE-SRV", "ZONE-HVC") else "ECO"
    injected_anomaly = "NONE"

    if random.random() < anomaly_prob:
        anomaly_type = random.choice([
            "OVERHEAT_SPIKE",
            "HUMIDITY_SURGE",
            "CO2_VENTILATION_FAULT",
            "ENERGY_WASTE",
            "SENSOR_NULL_GLITCH",
        ])
        injected_anomaly = anomaly_type

        if anomaly_type == "OVERHEAT_SPIKE":
            temp = round(th["temp_max"] + random.uniform(2.0, 7.5), 2)
            hvac_status = "ALERT"
        elif anomaly_type == "HUMIDITY_SURGE":
            humidity = round(min(98.0, th["humidity_max"] + random.uniform(8.0, 20.0)), 2)
        elif anomaly_type == "CO2_VENTILATION_FAULT":
            co2 = int(th["co2_max"] + random.uniform(250, 900))
            humidity = round(min(90.0, humidity + random.uniform(5.0, 12.0)), 2)
        elif anomaly_type == "ENERGY_WASTE":
            occupancy = 0
            power = round(th["idle_power_waste_kw"] + random.uniform(3.0, 8.0), 2)
            hvac_status = "ON"
        elif anomaly_type == "SENSOR_NULL_GLITCH":
            temp = None

    return {
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "building_id": building["building_id"],
        "building_name": building["building_name"],
        "city": building["city"],
        "zone_id": zone["zone_id"],
        "zone_name": zone["zone_name"],
        "floor": zone["floor"],
        "criticality": zone["criticality"],
        "sensor_id": sensor_id,
        "temperature_c": temp,
        "humidity_pct": humidity,
        "co2_ppm": co2,
        "power_kw": power,
        "occupancy_count": occupancy,
        "hvac_status": hvac_status,
        "injected_anomaly": injected_anomaly,
    }


def save_to_bronze(events: list[dict], bronze_dir: Path) -> None:
    bronze_dir.mkdir(parents=True, exist_ok=True)
    date_tag = datetime.now(timezone.utc).strftime("%Y%m%d")
    jsonl_path = bronze_dir / f"iot_telemetry_{date_tag}.jsonl"
    csv_path = bronze_dir / f"iot_telemetry_{date_tag}.csv"

    with open(jsonl_path, "a", encoding="utf-8") as jf:
        for ev in events:
            jf.write(json.dumps(ev) + "\n")

    write_header = not csv_path.exists()
    fieldnames = list(events[0].keys())
    with open(csv_path, "a", newline="", encoding="utf-8") as cf:
        writer = csv.DictWriter(cf, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        writer.writerows(events)


def send_to_event_hub(producer, events: list[dict], logger: logging.Logger) -> None:
    if producer is None:
        return
    try:
        batch = producer.create_batch()
        for ev in events:
            batch.add(EventData(json.dumps(ev)))
        producer.send_batch(batch)
    except Exception as exc:
        logger.error("Failed to send batch to Azure Event Hubs: %s", exc)


def run_simulator(cycles: int, interval: int, mode: str) -> None:
    load_dotenv()
    logger = setup_logger()
    config = load_config()

    building = config["building"]
    zones = config["zones"]
    anomaly_prob = config["simulation"]["anomaly_probability"]
    bronze_dir = Path(config["simulation"]["output_bronze_dir"])

    producer = None
    if mode in ("azure", "hybrid"):
        conn_str = os.getenv("AZURE_EVENTHUB_CONNECTION_STR", "").strip()
        hub_name = os.getenv("AZURE_EVENTHUB_NAME", "").strip()
        if conn_str and hub_name and EventHubProducerClient is not None:
            producer = EventHubProducerClient.from_connection_string(
                conn_str=conn_str, eventhub_name=hub_name
            )
            logger.info("Connected to Azure Event Hub: %s", hub_name)
        else:
            logger.warning("Azure Event Hubs credentials not set; falling back to local storage only.")

    logger.info("Starting Smart Building Simulator | mode=%s | interval=%ss | cycles=%s",
                mode, interval, "infinite" if cycles == 0 else cycles)

    cycle_num = 0
    try:
        while cycles == 0 or cycle_num < cycles:
            cycle_num += 1
            batch_events = [
                generate_sensor_reading(building, zone, sensor_id, anomaly_prob)
                for zone in zones
                for sensor_id in zone["sensors"]
            ]

            if mode in ("local", "hybrid"):
                save_to_bronze(batch_events, bronze_dir)
            if producer is not None:
                send_to_event_hub(producer, batch_events, logger)

            anomalies = [e for e in batch_events if e["injected_anomaly"] != "NONE"]
            logger.info(
                "Cycle %d | emitted=%d events | anomalies=%d",
                cycle_num, len(batch_events), len(anomalies)
            )
            if cycles == 0 or cycle_num < cycles:
                time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("Simulator stopped by user.")
    finally:
        if producer is not None:
            producer.close()
            logger.info("Closed Azure Event Hubs producer.")


if __name__ == "__main__":
    load_dotenv()
    cfg = load_config()
    parser = argparse.ArgumentParser(description="Smart Building IoT Telemetry Simulator")
    parser.add_argument("--cycles", type=int, default=0, help="Number of cycles (0 = infinite)")
    parser.add_argument("--interval", type=int, default=cfg["simulation"]["interval_seconds"], help="Seconds between cycles")
    parser.add_argument("--mode", choices=["local", "azure", "hybrid"], default=os.getenv("PIPELINE_MODE", "local"))
    args = parser.parse_args()

    run_simulator(cycles=args.cycles, interval=args.interval, mode=args.mode)
