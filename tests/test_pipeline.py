import logging
import sys
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.batch_etl.batch_etl import build_gold_tables, load_config, transform_to_silver
from src.common.validation import retry_with_backoff, validate_telemetry_event
from src.streaming.stream_processor import evaluate_event


class TestSmartBuildingPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.config = load_config()
        cls.thresholds_map = {z["zone_id"]: z["thresholds"] for z in cls.config["zones"]}
        cls.logger = logging.getLogger("test_pipeline")
        cls.logger.setLevel(logging.CRITICAL)

    def _sample_event(self, **overrides) -> dict:
        ev = {
            "event_id": "evt-001",
            "event_timestamp": "2026-11-30T01:00:00+00:00",
            "building_id": "BLDG-CAI-01",
            "building_name": "SmartBuild HQ Tower",
            "city": "Cairo",
            "zone_id": "ZONE-SRV",
            "zone_name": "Server Room",
            "floor": 1,
            "criticality": "HIGH",
            "sensor_id": "SNS-SRV-01",
            "temperature_c": 21.5,
            "humidity_pct": 46.0,
            "co2_ppm": 500,
            "power_kw": 15.0,
            "occupancy_count": 1,
            "hvac_status": "ON",
            "injected_anomaly": "NONE",
        }
        ev.update(overrides)
        return ev

    def test_schema_validation_valid_event(self) -> None:
        ok, errs = validate_telemetry_event(self._sample_event())
        self.assertTrue(ok)
        self.assertEqual(errs, [])

    def test_schema_validation_catches_missing_and_bad_timestamp(self) -> None:
        bad = self._sample_event(event_timestamp="not-a-date")
        del bad["sensor_id"]
        ok, errs = validate_telemetry_event(bad)
        self.assertFalse(ok)
        self.assertTrue(any("sensor_id" in e for e in errs))
        self.assertTrue(any("ISO-8601" in e for e in errs))

    def test_idempotency_deduplicates_replayed_events(self) -> None:
        df = pd.DataFrame([self._sample_event(event_id="dup-1"), self._sample_event(event_id="dup-1")])
        silver, _ = transform_to_silver(df, self.config, self.logger)
        self.assertEqual(len(silver), 1)
        self.assertEqual(float(silver.iloc[0]["temp_zscore"]), 0.0)

    def test_null_temperature_imputation_and_edge_case(self) -> None:
        df = pd.DataFrame([
            self._sample_event(event_id="e1", temperature_c=20.0),
            self._sample_event(event_id="e2", temperature_c=22.0),
            self._sample_event(event_id="e3", temperature_c=None),
        ])
        silver, _ = transform_to_silver(df, self.config, self.logger)
        self.assertEqual(int(silver["temperature_c"].isna().sum()), 0)
        self.assertEqual(float(silver[silver["event_id"] == "e3"]["temperature_c"].iloc[0]), 21.0)

    def test_stream_alert_engine_overheat_and_idle_waste(self) -> None:
        overheat_alerts = evaluate_event(self._sample_event(temperature_c=31.0), self.thresholds_map)
        self.assertTrue(any(a["alert_type"] == "OVERHEAT_BREACH" and a["severity"] == "CRITICAL" for a in overheat_alerts))

        waste_ev = self._sample_event(zone_id="ZONE-CNF", zone_name="Conference Hall", occupancy_count=0, power_kw=10.5)
        waste_alerts = evaluate_event(waste_ev, self.thresholds_map)
        self.assertTrue(any(a["alert_type"] == "ENERGY_WASTE_IDLE" for a in waste_alerts))

    def test_gold_lineage_reconciliation(self) -> None:
        df = pd.DataFrame([self._sample_event(event_id="g1"), self._sample_event(event_id="g2", temperature_c=29.5)])
        silver, metrics = transform_to_silver(df, self.config, self.logger)
        gold = build_gold_tables(silver, metrics, self.config)
        self.assertEqual(len(gold["Fact_Sensor_Readings"]), 2)
        self.assertEqual(int(gold["Fact_Zone_Hourly_Summary"]["reading_count"].sum()), 2)

    def test_retry_with_backoff_recovers_transient_failure(self) -> None:
        state = {"calls": 0}
        def flaky():
            state["calls"] += 1
            if state["calls"] < 2:
                raise ConnectionError("Transient network drop")
            return "CONNECTED"
        self.assertEqual(retry_with_backoff(flaky, max_retries=3, base_delay=0.01), "CONNECTED")
        self.assertEqual(state["calls"], 2)


if __name__ == "__main__":
    unittest.main()