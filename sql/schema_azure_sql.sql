-- Smart Building IoT Data Warehouse (Star Schema - Microsoft T-SQL)

CREATE TABLE Dim_Zone (
    zone_id VARCHAR(20) PRIMARY KEY,
    building_id VARCHAR(20) NOT NULL,
    building_name NVARCHAR(100) NOT NULL,
    city NVARCHAR(50) NOT NULL,
    zone_name NVARCHAR(100) NOT NULL,
    floor INT NOT NULL,
    criticality VARCHAR(10) NOT NULL
);

CREATE TABLE Dim_Sensor (
    sensor_id VARCHAR(20) PRIMARY KEY,
    zone_id VARCHAR(20) NOT NULL,
    sensor_type VARCHAR(50) NOT NULL DEFAULT 'Multi-Telemetry IoT',
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    CONSTRAINT FK_DimSensor_Zone FOREIGN KEY (zone_id) REFERENCES Dim_Zone(zone_id)
);

CREATE TABLE Fact_Sensor_Readings (
    reading_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id VARCHAR(50) NOT NULL UNIQUE,
    event_timestamp DATETIME2 NOT NULL,
    reading_date DATE NOT NULL,
    reading_hour INT NOT NULL,
    sensor_id VARCHAR(20) NOT NULL,
    zone_id VARCHAR(20) NOT NULL,
    temperature_c FLOAT NOT NULL,
    humidity_pct FLOAT NOT NULL,
    co2_ppm INT NOT NULL,
    power_kw FLOAT NOT NULL,
    occupancy_count INT NOT NULL,
    hvac_status VARCHAR(10) NOT NULL,
    is_anomaly BIT NOT NULL,
    anomaly_reason VARCHAR(100) NOT NULL,
    temp_zscore FLOAT NOT NULL,
    CONSTRAINT FK_FactReadings_Sensor FOREIGN KEY (sensor_id) REFERENCES Dim_Sensor(sensor_id),
    CONSTRAINT FK_FactReadings_Zone FOREIGN KEY (zone_id) REFERENCES Dim_Zone(zone_id)
);

CREATE TABLE Fact_Zone_Hourly_Summary (
    summary_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    zone_id VARCHAR(20) NOT NULL,
    reading_date DATE NOT NULL,
    reading_hour INT NOT NULL,
    avg_temp_c FLOAT NOT NULL,
    max_temp_c FLOAT NOT NULL,
    avg_humidity_pct FLOAT NOT NULL,
    avg_co2_ppm FLOAT NOT NULL,
    total_power_kw FLOAT NOT NULL,
    avg_occupancy FLOAT NOT NULL,
    anomaly_count INT NOT NULL,
    reading_count INT NOT NULL,
    CONSTRAINT FK_FactSummary_Zone FOREIGN KEY (zone_id) REFERENCES Dim_Zone(zone_id)
);

CREATE TABLE Fact_Alerts (
    alert_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id VARCHAR(50) NOT NULL,
    alert_timestamp DATETIME2 NOT NULL,
    zone_id VARCHAR(20) NOT NULL,
    sensor_id VARCHAR(20) NOT NULL,
    severity VARCHAR(15) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,
    metric_value FLOAT NOT NULL,
    threshold_value FLOAT NOT NULL,
    message NVARCHAR(255) NOT NULL,
    CONSTRAINT FK_FactAlerts_Zone FOREIGN KEY (zone_id) REFERENCES Dim_Zone(zone_id),
    CONSTRAINT FK_FactAlerts_Sensor FOREIGN KEY (sensor_id) REFERENCES Dim_Sensor(sensor_id)
);

CREATE INDEX IX_FactReadings_Zone_Time ON Fact_Sensor_Readings (zone_id, event_timestamp);
CREATE INDEX IX_FactAlerts_Severity_Time ON Fact_Alerts (severity, alert_timestamp);
