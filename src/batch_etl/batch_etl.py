import logging
import os
from pathlib import Path
from urllib.parse import quote_plus

import numpy as np
import pandas as pd
import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

try:
    from azure.storage.filedatalake import DataLakeServiceClient
except ImportError:
    DataLakeServiceClient = None


def setup_logger() -> logging.Logger:
    Path("logs").mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("batch_etl")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
        fh = logging.FileHandler("logs/batch_etl.log", encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        logger.addHandler(fh)
        logger.addHandler(sh)
    return logger


def load_config(config_path: str = "config/building_config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def extract_bronze(bronze_dir: Path, logger: logging.Logger) -> pd.DataFrame:
    csv_files = sorted(bronze_dir.glob("iot_telemetry_*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No Bronze CSV files found in {bronze_dir}")
    frames = [pd.read_csv(fp) for fp in csv_files]
    df = pd.concat(frames, ignore_index=True)
    logger.info("Extracted %d raw rows from %d Bronze file(s).", len(df), len(csv_files))
    return df


def classify_anomaly(row: pd.Series, thresholds_map: dict) -> tuple[int, str]:
    th = thresholds_map[row["zone_id"]]
    reasons = []

    if row["temperature_c"] > th["temp_max"]:
        reasons.append("OVERHEAT_BREACH")
    elif row["temperature_c"] < th["temp_min"]:
        reasons.append("UNDERCOOL_BREACH")

    if row["humidity_pct"] > th["humidity_max"] or row["humidity_pct"] < th["humidity_min"]:
        reasons.append("HUMIDITY_BREACH")

    if row["co2_ppm"] > th["co2_max"]:
        reasons.append("CO2_VENTILATION_BREACH")

    if row["power_kw"] > th["power_max"]:
        reasons.append("POWER_OVERLOAD")
    elif row["occupancy_count"] == 0 and row["power_kw"] > th["idle_power_waste_kw"]:
        reasons.append("ENERGY_WASTE_IDLE")

    if not reasons and abs(row["temp_zscore"]) >= 2.5:
        reasons.append("STATISTICAL_TEMP_OUTLIER")

    if reasons:
        return 1, "|".join(reasons)
    return 0, "NORMAL"


def transform_to_silver(df: pd.DataFrame, config: dict, logger: logging.Logger) -> pd.DataFrame:
    initial_rows = len(df)
    df = df.drop_duplicates(subset=["event_id"]).copy()
    dupes_removed = initial_rows - len(df)

    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True)
    df["reading_date"] = df["event_timestamp"].dt.strftime("%Y-%m-%d")
    df["reading_hour"] = df["event_timestamp"].dt.hour

    null_temp_count = int(df["temperature_c"].isna().sum())
    if null_temp_count > 0:
        zone_medians = df.groupby("zone_id")["temperature_c"].transform("median")
        df["temperature_c"] = df["temperature_c"].fillna(zone_medians).fillna(df["temperature_c"].median())
        logger.info("Imputed %d null temperature readings using zone median.", null_temp_count)

    zone_mean = df.groupby("zone_id")["temperature_c"].transform("mean")
    zone_std = df.groupby("zone_id")["temperature_c"].transform("std").replace(0, np.nan)
    df["temp_zscore"] = ((df["temperature_c"] - zone_mean) / zone_std).fillna(0.0).round(3)

    thresholds_map = {z["zone_id"]: z["thresholds"] for z in config["zones"]}
    flags = df.apply(lambda r: classify_anomaly(r, thresholds_map), axis=1)
    df["is_anomaly"] = [f[0] for f in flags]
    df["anomaly_reason"] = [f[1] for f in flags]

    logger.info(
        "Silver transform complete | clean_rows=%d | dupes_removed=%d | anomalies_flagged=%d",
        len(df), dupes_removed, int(df["is_anomaly"].sum())
    )
    return df


def build_gold_tables(silver_df: pd.DataFrame, config: dict) -> dict[str, pd.DataFrame]:
    building = config["building"]
    dim_zone = pd.DataFrame([
        {
            "zone_id": z["zone_id"],
            "building_id": building["building_id"],
            "building_name": building["building_name"],
            "city": building["city"],
            "zone_name": z["zone_name"],
            "floor": z["floor"],
            "criticality": z["criticality"],
        }
        for z in config["zones"]
    ])

    dim_sensor = pd.DataFrame([
        {
            "sensor_id": s,
            "zone_id": z["zone_id"],
            "sensor_type": "Multi-Telemetry IoT",
            "status": "ACTIVE",
        }
        for z in config["zones"]
        for s in z["sensors"]
    ])

    fact_readings = silver_df[[
        "event_id", "event_timestamp", "reading_date", "reading_hour",
        "sensor_id", "zone_id", "temperature_c", "humidity_pct",
        "co2_ppm", "power_kw", "occupancy_count", "hvac_status",
        "is_anomaly", "anomaly_reason", "temp_zscore"
    ]].copy()
    fact_readings["event_timestamp"] = fact_readings["event_timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")

    fact_hourly = (
        silver_df.groupby(["zone_id", "reading_date", "reading_hour"], as_index=False)
        .agg(
            avg_temp_c=("temperature_c", "mean"),
            max_temp_c=("temperature_c", "max"),
            avg_humidity_pct=("humidity_pct", "mean"),
            avg_co2_ppm=("co2_ppm", "mean"),
            total_power_kw=("power_kw", "sum"),
            avg_occupancy=("occupancy_count", "mean"),
            anomaly_count=("is_anomaly", "sum"),
            reading_count=("event_id", "count"),
        )
    )
    for col in ["avg_temp_c", "max_temp_c", "avg_humidity_pct", "avg_co2_ppm", "total_power_kw", "avg_occupancy"]:
        fact_hourly[col] = fact_hourly[col].round(2)

    return {
        "Dim_Zone": dim_zone,
        "Dim_Sensor": dim_sensor,
        "Fact_Sensor_Readings": fact_readings,
        "Fact_Zone_Hourly_Summary": fact_hourly,
    }


def load_to_sqlite(tables: dict[str, pd.DataFrame], db_path: Path, logger: logging.Logger) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    engine = create_engine(f"sqlite:///{db_path.as_posix()}")
    for name, df in tables.items():
        df.to_sql(name, con=engine, if_exists="replace", index=False)

    with engine.begin() as conn:
        conn.execute(text("""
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
                message TEXT NOT NULL
            )
        """))
    logger.info("Loaded Star Schema into local SQLite Data Warehouse: %s", db_path)


def upload_to_adls(local_files: list[tuple[Path, str]], logger: logging.Logger) -> None:
    account = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "").strip()
    fs_name = os.getenv("AZURE_STORAGE_FILESYSTEM", "iot-datalake").strip()
    if not (account and key and DataLakeServiceClient):
        logger.warning("ADLS Gen2 credentials not set; skipping cloud Data Lake upload.")
        return

    service = DataLakeServiceClient(
        account_url=f"https://{account}.dfs.core.windows.net",
        credential=key,
    )
    fs_client = service.get_file_system_client(fs_name)
    for local_path, remote_path in local_files:
        file_client = fs_client.get_file_client(remote_path)
        with open(local_path, "rb") as f:
            file_client.upload_data(f.read(), overwrite=True)
        logger.info("Uploaded %s -> adls://%s/%s", local_path, fs_name, remote_path)


def load_to_azure_sql(tables: dict[str, pd.DataFrame], logger: logging.Logger) -> None:
    server = os.getenv("AZURE_SQL_SERVER", "").strip()
    database = os.getenv("AZURE_SQL_DATABASE", "").strip()
    user = os.getenv("AZURE_SQL_USERNAME", "").strip()
    password = os.getenv("AZURE_SQL_PASSWORD", "").strip()
    if not all([server, database, user, password]):
        logger.warning("Azure SQL credentials not set; skipping Azure SQL load.")
        return

    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={server};DATABASE={database};UID={user};PWD={password};"
        f"Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )
    engine = create_engine(f"mssql+pyodbc:///?odbc_connect={quote_plus(conn_str)}")
    for name, df in tables.items():
        df.to_sql(name, con=engine, if_exists="replace", index=False)
    logger.info("Loaded Star Schema into Azure SQL Database: %s/%s", server, database)


def run_batch_etl() -> None:
    load_dotenv()
    logger = setup_logger()
    config = load_config()
    mode = os.getenv("PIPELINE_MODE", "local").lower()

    bronze_dir = Path(config["simulation"]["output_bronze_dir"])
    silver_dir = Path("data/silver")
    gold_dir = Path("data/gold")
    silver_dir.mkdir(parents=True, exist_ok=True)
    gold_dir.mkdir(parents=True, exist_ok=True)

    raw_df = extract_bronze(bronze_dir, logger)
    silver_df = transform_to_silver(raw_df, config, logger)

    silver_parquet = silver_dir / "iot_readings_clean.parquet"
    silver_csv = silver_dir / "iot_readings_clean.csv"
    silver_df.to_parquet(silver_parquet, index=False)
    silver_df.to_csv(silver_csv, index=False)
    logger.info("Saved Silver dataset: %s", silver_parquet)

    gold_tables = build_gold_tables(silver_df, config)
    gold_parquet = gold_dir / "zone_hourly_kpis.parquet"
    gold_csv = gold_dir / "zone_hourly_kpis.csv"
    gold_tables["Fact_Zone_Hourly_Summary"].to_parquet(gold_parquet, index=False)
    gold_tables["Fact_Zone_Hourly_Summary"].to_csv(gold_csv, index=False)
    logger.info("Saved Gold KPIs: %s", gold_parquet)

    if mode in ("local", "hybrid"):
        load_to_sqlite(gold_tables, gold_dir / "smart_building_dw.db", logger)

    if mode in ("azure", "hybrid"):
        upload_to_adls([
            (silver_parquet, "silver/iot_readings_clean.parquet"),
            (gold_parquet, "gold/zone_hourly_kpis.parquet"),
        ], logger)
        load_to_azure_sql(gold_tables, logger)


if __name__ == "__main__":
    run_batch_etl()
