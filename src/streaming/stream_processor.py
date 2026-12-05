import argparse
import json
import logging
import os
import sqlite3
import time
from pathlib import Path

import requests
import yaml
from dotenv import load_dotenv

try:
    from azure.eventhub import EventHubConsumerClient
except ImportError:
    EventHubConsumerClient = None


def setup_logger() -> logging.Logger:
    Path("logs").mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("stream_alerts")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
        fh = logging.FileHandler("logs/alerts.log", encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        logger.addHandler(fh)
        logger.addHandler(sh)
    return logger


def load_config(config_path: str = "config/building_config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def init_alerts_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS Fact_Alerts (
            alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL,
            alert_timestamp TEXT NOT NULL,
            zone_id TEXT NOT NULL,
            sensor_id TEXT NOT NULL,
            severity TEXT NOT NULL,
            alert_type TEXT NOT NULL,
            metric_value REAL NOT NULL,
            threshold_value REAL NOT NULL,
            message TEXT NOT NULL,
            UNIQUE(event_id, alert_type)
        )
    """)
    conn.commit()
    return conn


def evaluate_event(event: dict, thresholds_map: dict) -> list[dict]:
    zone_id = event.get("zone_id")
    if zone_id not in thresholds_map:
        return []

    th = thresholds_map[zone_id]
    alerts = []
    temp = event.get("temperature_c")
    hum = event.get("humidity_pct")
    co2 = event.get("co2_ppm")
    power = event.get("power_kw")
    occ = event.get("occupancy_count")
    zone_name = event.get("zone_name", zone_id)
    sensor_id = event.get("sensor_id", "UNKNOWN")
    criticality = event.get("criticality", "MEDIUM")

    def make_alert(severity: str, alert_type: str, val: float, limit: float, msg: str) -> dict:
        return {
            "event_id": event["event_id"],
            "alert_timestamp": event["event_timestamp"],
            "zone_id": zone_id,
            "sensor_id": sensor_id,
            "severity": severity,
            "alert_type": alert_type,
            "metric_value": float(val),
            "threshold_value": float(limit),
            "message": msg,
        }

    if temp is None:
        alerts.append(make_alert(
            "WARNING", "SENSOR_MALFUNCTION", 0.0, 0.0,
            f"Null temperature glitch in {zone_name} ({sensor_id})"
        ))
    elif temp > th["temp_max"]:
        sev = "CRITICAL" if criticality == "HIGH" else "WARNING"
        alerts.append(make_alert(
            sev, "OVERHEAT_BREACH", temp, th["temp_max"],
            f"Overheat in {zone_name} ({sensor_id}): {temp}C > {th['temp_max']}C"
        ))
    elif temp < th["temp_min"]:
        alerts.append(make_alert(
            "WARNING", "UNDERCOOL_BREACH", temp, th["temp_min"],
            f"Undercooling in {zone_name} ({sensor_id}): {temp}C < {th['temp_min']}C"
        ))

    if hum is not None and (hum > th["humidity_max"] or hum < th["humidity_min"]):
        limit = th["humidity_max"] if hum > th["humidity_max"] else th["humidity_min"]
        alerts.append(make_alert(
            "WARNING", "HUMIDITY_BREACH", hum, limit,
            f"Humidity breach in {zone_name} ({sensor_id}): {hum}% (limit {limit}%)"
        ))

    if co2 is not None and co2 > th["co2_max"]:
        sev = "CRITICAL" if co2 > th["co2_max"] + 400 else "WARNING"
        alerts.append(make_alert(
            sev, "CO2_VENTILATION_FAULT", co2, th["co2_max"],
            f"High CO2 in {zone_name} ({sensor_id}): {co2} ppm > {th['co2_max']} ppm"
        ))

    if power is not None and power > th["power_max"]:
        alerts.append(make_alert(
            "CRITICAL", "POWER_OVERLOAD", power, th["power_max"],
            f"Power overload in {zone_name} ({sensor_id}): {power} kW > {th['power_max']} kW"
        ))
    elif power is not None and occ == 0 and power > th["idle_power_waste_kw"]:
        alerts.append(make_alert(
            "WARNING", "ENERGY_WASTE_IDLE", power, th["idle_power_waste_kw"],
            f"Idle energy waste in {zone_name} ({sensor_id}): {power} kW with 0 occupancy"
        ))

    return alerts


def send_webhook(alert: dict, webhook_url: str, logger: logging.Logger) -> None:
    if not webhook_url or alert["severity"] != "CRITICAL":
        return
    try:
        payload = {"content": f"[{alert['severity']}] {alert['alert_type']}: {alert['message']}"}
        requests.post(webhook_url, json=payload, timeout=5)
    except Exception as exc:
        logger.warning("Webhook delivery failed: %s", exc)


def persist_alerts(alerts: list[dict], conn: sqlite3.Connection, out_jsonl: Path, webhook_url: str, logger: logging.Logger) -> int:
    saved = 0
    out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    with open(out_jsonl, "a", encoding="utf-8") as jf:
        for alert in alerts:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO Fact_Alerts
                (event_id, alert_timestamp, zone_id, sensor_id, severity, alert_type, metric_value, threshold_value, message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    alert["event_id"], alert["alert_timestamp"], alert["zone_id"],
                    alert["sensor_id"], alert["severity"], alert["alert_type"],
                    alert["metric_value"], alert["threshold_value"], alert["message"]
                ),
            )
            if cur.rowcount > 0:
                saved += 1
                jf.write(json.dumps(alert) + "\n")
                logger.warning("[%s] %s | %s", alert["severity"], alert["alert_type"], alert["message"])
                send_webhook(alert, webhook_url, logger)
    conn.commit()
    return saved


def process_local_stream(bronze_dir: Path, thresholds_map: dict, conn: sqlite3.Connection, out_jsonl: Path, webhook_url: str, replay: bool, logger: logging.Logger) -> None:
    files = sorted(bronze_dir.glob("iot_telemetry_*.jsonl"))
    if not files:
        logger.error("No Bronze JSONL files found in %s. Run the simulator first.", bronze_dir)
        return

    target_file = files[-1]
    logger.info("Streaming from local file: %s (replay=%s)", target_file, replay)

    total_events = 0
    total_alerts = 0
    with open(target_file, "r", encoding="utf-8") as f:
        if not replay:
            f.seek(0, os.SEEK_END)
            logger.info("Listening for live telemetry events... Press Ctrl+C to stop.")

        try:
            while True:
                line = f.readline()
                if not line:
                    if replay:
                        break
                    time.sleep(1)
                    continue
                event = json.loads(line)
                total_events += 1
                alerts = evaluate_event(event, thresholds_map)
                if alerts:
                    total_alerts += persist_alerts(alerts, conn, out_jsonl, webhook_url, logger)
        except KeyboardInterrupt:
            logger.info("Stream processor stopped by user.")

    logger.info("Stream processing complete | events_processed=%d | new_alerts_raised=%d", total_events, total_alerts)


def process_azure_stream(thresholds_map: dict, conn: sqlite3.Connection, out_jsonl: Path, webhook_url: str, logger: logging.Logger) -> None:
    conn_str = os.getenv("AZURE_EVENTHUB_CONNECTION_STR", "").strip()
    hub_name = os.getenv("AZURE_EVENTHUB_NAME", "").strip()
    if not (conn_str and hub_name and EventHubConsumerClient):
        logger.error("Azure Event Hubs credentials missing. Use --mode local or update .env.")
        return

    client = EventHubConsumerClient.from_connection_string(
        conn_str=conn_str, consumer_group="$Default", eventhub_name=hub_name
    )

    def on_event(partition_context, event):
        payload = json.loads(event.body_as_str(encoding="utf-8"))
        alerts = evaluate_event(payload, thresholds_map)
        if alerts:
            persist_alerts(alerts, conn, out_jsonl, webhook_url, logger)
        partition_context.update_checkpoint(event)

    logger.info("Listening to Azure Event Hub: %s... Press Ctrl+C to stop.", hub_name)
    try:
        with client:
            client.receive(on_event=on_event, starting_position="-1")
    except KeyboardInterrupt:
        logger.info("Azure Event Hub consumer stopped by user.")


def main() -> None:
    load_dotenv()
    logger = setup_logger()
    config = load_config()
    thresholds_map = {z["zone_id"]: z["thresholds"] for z in config["zones"]}
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()

    parser = argparse.ArgumentParser(description="Smart Building Real-time Stream & Alert Processor")
    parser.add_argument("--mode", choices=["local", "azure"], default="local")
    parser.add_argument("--replay", action="store_true", help="Replay existing Bronze JSONL file and exit")
    args = parser.parse_args()

    conn = init_alerts_db(Path("data/gold/smart_building_dw.db"))
    out_jsonl = Path("data/gold/alerts_output.jsonl")

    try:
        if args.mode == "azure":
            process_azure_stream(thresholds_map, conn, out_jsonl, webhook_url, logger)
        else:
            process_local_stream(
                Path(config["simulation"]["output_bronze_dir"]),
                thresholds_map, conn, out_jsonl, webhook_url, args.replay, logger
            )
    finally:
        conn.close()


if __name__ == "__main__":
    main()