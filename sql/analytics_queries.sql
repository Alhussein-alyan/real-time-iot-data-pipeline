-- SmartBuild HQ Data Warehouse — Production T-SQL Analytics Queries (SSMS / Azure SQL)
USE SmartBuildingDW;
GO

-- 1. Zone SLA Compliance Rate & Health Ranking (CTE + Window Function)
WITH ZoneStats AS (
    SELECT
        z.zone_name,
        z.floor,
        z.criticality,
        COUNT(*) AS total_readings,
        SUM(CAST(r.is_anomaly AS INT)) AS anomaly_readings,
        ROUND(AVG(r.temperature_c), 2) AS avg_temp_c,
        ROUND(AVG(r.power_kw), 2) AS avg_power_kw
    FROM Fact_Sensor_Readings r
    JOIN Dim_Zone z ON r.zone_id = z.zone_id
    GROUP BY z.zone_name, z.floor, z.criticality
)
SELECT
    zone_name,
    floor,
    criticality,
    total_readings,
    anomaly_readings,
    ROUND(100.0 * (total_readings - anomaly_readings) / NULLIF(total_readings, 0), 2) AS sla_compliance_pct,
    avg_temp_c,
    avg_power_kw,
    DENSE_RANK() OVER (ORDER BY (100.0 * (total_readings - anomaly_readings) / NULLIF(total_readings, 0)) DESC) AS health_rank
FROM ZoneStats
ORDER BY health_rank;
GO

-- 2. Top Anomalous IoT Sensors by Alert Severity
SELECT
    a.sensor_id,
    z.zone_name,
    COUNT(*) AS total_alerts,
    SUM(CASE WHEN a.severity = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_alerts,
    SUM(CASE WHEN a.severity = 'WARNING' THEN 1 ELSE 0 END) AS warning_alerts,
    MAX(a.alert_timestamp) AS last_alert_utc
FROM Fact_Alerts a
JOIN Dim_Zone z ON a.zone_id = z.zone_id
GROUP BY a.sensor_id, z.zone_name
ORDER BY critical_alerts DESC, total_alerts DESC;
GO

-- 3. Idle Energy Waste Detection (High Power Draw with Zero Occupancy)
SELECT
    z.zone_name,
    r.sensor_id,
    COUNT(*) AS idle_waste_events,
    ROUND(AVG(r.power_kw), 2) AS avg_wasted_kw,
    ROUND(SUM(r.power_kw * (5.0 / 3600.0)), 4) AS estimated_wasted_kwh
FROM Fact_Sensor_Readings r
JOIN Dim_Zone z ON r.zone_id = z.zone_id
WHERE r.anomaly_reason LIKE '%ENERGY_WASTE_IDLE%'
GROUP BY z.zone_name, r.sensor_id
ORDER BY estimated_wasted_kwh DESC;
GO

-- 4. Hourly Peak Temperature & Energy Demand Across Building Zones
SELECT
    z.zone_name,
    h.reading_date,
    h.reading_hour,
    h.avg_temp_c,
    h.max_temp_c,
    h.avg_co2_ppm,
    h.anomaly_count,
    h.reading_count
FROM Fact_Zone_Hourly_Summary h
JOIN Dim_Zone z ON h.zone_id = z.zone_id
ORDER BY h.reading_date DESC, h.reading_hour DESC, h.anomaly_count DESC;
GO

-- 5. Alert Distribution & Percentage Share by Alert Type
SELECT
    alert_type,
    severity,
    COUNT(*) AS alert_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS share_pct
FROM Fact_Alerts
GROUP BY alert_type, severity
ORDER BY alert_count DESC;
GO

-- 6. Rolling 5-Reading Moving Average Temperature per Sensor (Window Function)
SELECT TOP 50
    sensor_id,
    event_timestamp,
    temperature_c,
    ROUND(AVG(temperature_c) OVER (
        PARTITION BY sensor_id
        ORDER BY event_timestamp
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ), 2) AS moving_avg_5_temp_c,
    temp_zscore,
    anomaly_reason
FROM Fact_Sensor_Readings
ORDER BY event_timestamp DESC;
GO
