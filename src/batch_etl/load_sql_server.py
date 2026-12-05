import sqlite3
from pathlib import Path

import pandas as pd
import pyodbc

SQLITE_DB = Path("data/gold/smart_building_dw.db")
SERVER = "localhost"
DATABASE = "SmartBuildingDW"


def pick_odbc_driver() -> str:
    drivers = pyodbc.drivers()
    for preferred in ("ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server", "SQL Server"):
        if preferred in drivers:
            return preferred
    raise RuntimeError(f"No SQL Server ODBC driver found. Available: {drivers}")


def load_to_local_sql_server() -> None:
    if not SQLITE_DB.exists():
        raise FileNotFoundError(f"Local DW not found at {SQLITE_DB}. Run batch_etl.py first.")

    driver = pick_odbc_driver()
    conn_str = (
        f"DRIVER={{{driver}}};SERVER={SERVER};DATABASE={DATABASE};"
        f"Trusted_Connection=yes;TrustServerCertificate=yes;"
    )
    print(f"Connecting to SQL Server ({SERVER}/{DATABASE}) using '{driver}'...")

    src = sqlite3.connect(SQLITE_DB)
    dst = pyodbc.connect(conn_str)
    cur = dst.cursor()

    try:
        # Clear tables in FK-safe order (Facts first, then Dimensions)
        for tbl in ("Fact_Alerts", "Fact_Zone_Hourly_Summary", "Fact_Sensor_Readings", "Dim_Sensor", "Dim_Zone"):
            cur.execute(f"DELETE FROM {tbl}")
        dst.commit()

        # Load Dimensions
        dim_zone = pd.read_sql_query("SELECT zone_id, building_id, building_name, city, zone_name, floor, criticality FROM Dim_Zone", src)
        for r in dim_zone.itertuples(index=False):
            cur.execute(
                "INSERT INTO Dim_Zone (zone_id, building_id, building_name, city, zone_name, floor, criticality) VALUES (?, ?, ?, ?, ?, ?, ?)",
                tuple(r),
            )

        dim_sensor = pd.read_sql_query("SELECT sensor_id, zone_id, sensor_type, status FROM Dim_Sensor", src)
        for r in dim_sensor.itertuples(index=False):
            cur.execute(
                "INSERT INTO Dim_Sensor (sensor_id, zone_id, sensor_type, status) VALUES (?, ?, ?, ?)",
                tuple(r),
            )

        # Load Facts
        fact_readings = pd.read_sql_query("""
            SELECT event_id, event_timestamp, reading_date, reading_hour, sensor_id, zone_id,
                   temperature_c, humidity_pct, co2_ppm, power_kw, occupancy_count, hvac_status,
                   is_anomaly, anomaly_reason, temp_zscore
            FROM Fact_Sensor_Readings
        """, src)
        for r in fact_readings.itertuples(index=False):
            cur.execute("""
                INSERT INTO Fact_Sensor_Readings
                (event_id, event_timestamp, reading_date, reading_hour, sensor_id, zone_id,
                 temperature_c, humidity_pct, co2_ppm, power_kw, occupancy_count, hvac_status,
                 is_anomaly, anomaly_reason, temp_zscore)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, tuple(r))

        fact_hourly = pd.read_sql_query("""
            SELECT zone_id, reading_date, reading_hour, avg_temp_c, max_temp_c, avg_humidity_pct,
                   avg_co2_ppm, total_power_kw, avg_occupancy, anomaly_count, reading_count
            FROM Fact_Zone_Hourly_Summary
        """, src)
        for r in fact_hourly.itertuples(index=False):
            cur.execute("""
                INSERT INTO Fact_Zone_Hourly_Summary
                (zone_id, reading_date, reading_hour, avg_temp_c, max_temp_c, avg_humidity_pct,
                 avg_co2_ppm, total_power_kw, avg_occupancy, anomaly_count, reading_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, tuple(r))

        fact_alerts = pd.read_sql_query("""
            SELECT event_id, alert_timestamp, zone_id, sensor_id, severity, alert_type,
                   metric_value, threshold_value, message
            FROM Fact_Alerts
        """, src)
        for r in fact_alerts.itertuples(index=False):
            ts_clean = str(r.alert_timestamp).replace("T", " ").split("+")[0][:19]
            cur.execute("""
                INSERT INTO Fact_Alerts
                (event_id, alert_timestamp, zone_id, sensor_id, severity, alert_type,
                 metric_value, threshold_value, message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                r.event_id, ts_clean, r.zone_id, r.sensor_id, r.severity,
                r.alert_type, float(r.metric_value), float(r.threshold_value), r.message
            ))

        dst.commit()
        print(
            f"SQL Server load complete | Dim_Zone={len(dim_zone)} | Dim_Sensor={len(dim_sensor)} | "
            f"Fact_Sensor_Readings={len(fact_readings)} | Fact_Zone_Hourly_Summary={len(fact_hourly)} | "
            f"Fact_Alerts={len(fact_alerts)}"
        )
    finally:
        src.close()
        dst.close()


if __name__ == "__main__":
    load_to_local_sql_server()