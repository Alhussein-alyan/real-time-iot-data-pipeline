import logging
import sys
import time
import tracemalloc
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.batch_etl.batch_etl import build_gold_tables, load_config, transform_to_silver
from src.simulator.iot_simulator import generate_sensor_reading
from src.streaming.stream_processor import evaluate_event


def run_benchmark(scales: tuple[int, ...] = (1000, 5000, 10000)) -> None:
    config = load_config()
    building = config["building"]
    zones = config["zones"]
    anomaly_prob = config["simulation"]["anomaly_probability"]
    thresholds_map = {z["zone_id"]: z["thresholds"] for z in zones}

    logger = logging.getLogger("benchmark")
    logger.setLevel(logging.CRITICAL)

    results = []
    for n_events in scales:
        events = []
        while len(events) < n_events:
            for z in zones:
                for s in z["sensors"]:
                    if len(events) < n_events:
                        events.append(generate_sensor_reading(building, z, s, anomaly_prob))

        df = pd.DataFrame(events)
        tracemalloc.start()
        t0 = time.perf_counter()

        silver_df, metrics_df = transform_to_silver(df, config, logger)
        _ = build_gold_tables(silver_df, metrics_df, config)
        alerts_raised = sum(len(evaluate_event(ev, thresholds_map)) for ev in events)

        elapsed_s = time.perf_counter() - t0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        throughput = round(n_events / elapsed_s, 1)
        avg_latency_ms = round((elapsed_s / n_events) * 1000, 3)
        peak_mb = round(peak_bytes / (1024 * 1024), 2)

        results.append({
            "events_processed": n_events,
            "elapsed_sec": round(elapsed_s, 3),
            "throughput_events_per_sec": throughput,
            "avg_latency_ms": avg_latency_ms,
            "peak_memory_mb": peak_mb,
            "alerts_detected": alerts_raised,
        })

    res_df = pd.DataFrame(results)
    out_path = Path("docs/sample_data/benchmark_results.csv")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    res_df.to_csv(out_path, index=False)
    print("\n=== SmartBuild IoT Pipeline Performance Benchmark ===")
    print(res_df.to_string(index=False))
    print(f"\nSaved to {out_path}")


if __name__ == "__main__":
    run_benchmark()