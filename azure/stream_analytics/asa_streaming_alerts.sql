-- Azure Stream Analytics Query (Smart Building Real-time Telemetry & Alerting)

WITH TelemetryStream AS (
    SELECT
        event_id,
        CAST(event_timestamp AS datetime) AS event_time,
        building_id,
        zone_id,
        zone_name,
        floor,
        criticality,
        sensor_id,
        CAST(temperature_c AS float) AS temperature_c,
        CAST(humidity_pct AS float) AS humidity_pct,
        CAST(co2_ppm AS bigint) AS co2_ppm,
        CAST(power_kw AS float) AS power_kw,
        CAST(occupancy_count AS bigint) AS occupancy_count,
        hvac_status
    FROM EventHub_IoT_Input TIMESTAMP BY CAST(event_timestamp AS datetime)
    WHERE temperature_c IS NOT NULL
)

-- 1. Real-time 1-Minute Tumbling Window KPIs -> Power BI Streaming Dataset
SELECT
    System.Timestamp() AS window_end_time,
    zone_id,
    zone_name,
    AVG(temperature_c) AS avg_temp_c,
    MAX(temperature_c) AS max_temp_c,
    AVG(humidity_pct) AS avg_humidity_pct,
    AVG(co2_ppm) AS avg_co2_ppm,
    SUM(power_kw) AS total_power_kw,
    AVG(occupancy_count) AS avg_occupancy,
    COUNT(*) AS event_count
INTO PowerBI_Live_Output
FROM TelemetryStream
GROUP BY
    zone_id,
    zone_name,
    TumblingWindow(minute, 1);

-- 2. Real-time Threshold & Composite Alert Detection -> Azure SQL Fact_Alerts
SELECT
    event_id,
    event_time AS alert_timestamp,
    zone_id,
    sensor_id,
    CASE
        WHEN (zone_id = 'ZONE-SRV' AND temperature_c > 27.0)
          OR (zone_id = 'ZONE-HVC' AND temperature_c > 35.0)
          OR (zone_id IN ('ZONE-WRK', 'ZONE-CNF') AND temperature_c > 28.0) THEN 'CRITICAL'
        WHEN co2_ppm > 1100 THEN 'WARNING'
        WHEN humidity_pct > 65.0 OR humidity_pct < 30.0 THEN 'WARNING'
        WHEN occupancy_count = 0 AND power_kw > 8.0 AND zone_id IN ('ZONE-WRK', 'ZONE-CNF') THEN 'WARNING'
        ELSE 'INFO'
    END AS severity,
    CASE
        WHEN (zone_id = 'ZONE-SRV' AND temperature_c > 27.0)
          OR (zone_id = 'ZONE-HVC' AND temperature_c > 35.0)
          OR (zone_id IN ('ZONE-WRK', 'ZONE-CNF') AND temperature_c > 28.0) THEN 'OVERHEAT_BREACH'
        WHEN co2_ppm > 1100 THEN 'CO2_VENTILATION_FAULT'
        WHEN humidity_pct > 65.0 OR humidity_pct < 30.0 THEN 'HUMIDITY_BREACH'
        WHEN occupancy_count = 0 AND power_kw > 8.0 AND zone_id IN ('ZONE-WRK', 'ZONE-CNF') THEN 'ENERGY_WASTE_IDLE'
    END AS alert_type,
    temperature_c AS metric_value,
    27.0 AS threshold_value,
    CONCAT('Alert in ', zone_name, ' (', sensor_id, '): Temp=', CAST(temperature_c AS nvarchar(max)), 'C, CO2=', CAST(co2_ppm AS nvarchar(max)), 'ppm, Power=', CAST(power_kw AS nvarchar(max)), 'kW') AS message
INTO AzureSQL_Fact_Alerts
FROM TelemetryStream
WHERE
    (zone_id = 'ZONE-SRV' AND temperature_c > 27.0)
    OR (zone_id = 'ZONE-HVC' AND temperature_c > 35.0)
    OR (zone_id IN ('ZONE-WRK', 'ZONE-CNF') AND temperature_c > 28.0)
    OR co2_ppm > 1100
    OR humidity_pct > 65.0
    OR humidity_pct < 30.0
    OR (occupancy_count = 0 AND power_kw > 8.0 AND zone_id IN ('ZONE-WRK', 'ZONE-CNF'));
