import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import plotly.graph_objects as go
import streamlit as st

from core import (
    BRONZE_DIR,
    DB_PATH,
    GOLD_PARQUET,
    SILVER_PARQUET,
    get_pipeline_health,
    get_theme,
    inject_base_styles,
    load_all_data,
    style_chart,
)

theme = get_theme(st.session_state.get("theme_mode", "dark"))
inject_base_styles(theme)

st.html(f"""
<div style="font-size:1.5rem;font-weight:700;color:{theme['text']};letter-spacing:-0.02em;">Pipeline & Infrastructure Observability</div>
<div style="font-size:0.86rem;color:{theme['muted']};margin-bottom:0.8rem;">End-to-end execution flow, real latency percentiles (P50/P95), consumer lag, and searchable operational logs</div>
""")

health = get_pipeline_health()
data = load_all_data()
readings_df = data["readings"]
hourly_df = data["hourly"]
alerts_df = data["alerts"]
metrics_df = data["metrics"]

bronze_files = sorted(BRONZE_DIR.glob("iot_telemetry_*.jsonl"))
bronze_total_rows = sum(
    len(f.read_text(encoding="utf-8").splitlines()) for f in bronze_files
) if bronze_files else 0
silver_rows = len(readings_df)
consumer_lag = max(0, bronze_total_rows - silver_rows)
avg_eps = float(metrics_df["events_per_sec"].mean()) if not metrics_df.empty else 0.0


def file_mtime_str(p: Path) -> str:
    if not p.exists():
        return "Never"
    return datetime.fromtimestamp(p.stat().st_mtime, tz=timezone.utc).strftime("%H:%M:%S UTC")


def badge(status: str) -> str:
    s = status.upper()
    col = theme["ok"] if any(k in s for k in ("HEALTHY", "CONNECTED", "ACTIVE", "SYNCED")) else (theme["warn"] if any(k in s for k in ("IDLE", "PENDING", "LOCAL")) else theme["crit"])
    return f'<span style="color:{col};border:1px solid {col}55;background:{col}22;padding:2px 9px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.68rem;font-weight:600;">{status}</span>'


broker_mode_badge = "AZURE EVENT HUBS" if health["broker_status"] == "CONNECTED" else "LOCAL SIMULATION"
last_etl_ts = file_mtime_str(Path("logs/batch_etl.log"))
last_alert_ts = file_mtime_str(Path("logs/alerts.log"))
last_dw_ts = st.session_state.get("last_sql_sync", file_mtime_str(DB_PATH))

# Visual End-to-End Execution Flow (IoT -> Bronze -> Silver -> Gold)
st.html('<div class="sb-section">End-to-End Pipeline Execution Flow</div>')
st.html(f"""
<div style="display:grid;grid-template-columns:1fr 22px 1fr 22px 1fr 22px 1fr;gap:6px;align-items:center;margin-bottom:1rem;">
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.95rem;">
        <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">1. IoT → Bronze</div>
        <div style="margin:0.4rem 0;">{badge(broker_mode_badge)}</div>
        <div style="font-family:JetBrains Mono,monospace;font-size:0.76rem;color:{theme['text']};">{bronze_total_rows:,} raw events ({avg_eps:.1f}/s)</div>
        <div style="font-size:0.72rem;color:{theme['muted']};margin-top:2px;">{len(bronze_files)} file(s) · Last: {health['last_ingest']}</div>
    </div>
    <div style="text-align:center;color:{theme['accent']};font-weight:700;font-size:1.1rem;">→</div>
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.95rem;">
        <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">2. Stream Consumer</div>
        <div style="margin:0.4rem 0;">{badge(health['consumer_status'])}</div>
        <div style="font-family:JetBrains Mono,monospace;font-size:0.76rem;color:{theme['text']};">{len(alerts_df):,} alerts · Lag: {consumer_lag}</div>
        <div style="font-size:0.72rem;color:{theme['muted']};margin-top:2px;">Last check: {last_alert_ts}</div>
    </div>
    <div style="text-align:center;color:{theme['accent']};font-weight:700;font-size:1.1rem;">→</div>
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.95rem;">
        <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">3. Silver Batch ETL</div>
        <div style="margin:0.4rem 0;">{badge(health['etl_status'])}</div>
        <div style="font-family:JetBrains Mono,monospace;font-size:0.76rem;color:{theme['text']};">{silver_rows:,} clean rows written</div>
        <div style="font-size:0.72rem;color:{theme['muted']};margin-top:2px;">Last run: {last_etl_ts}</div>
    </div>
    <div style="text-align:center;color:{theme['accent']};font-weight:700;font-size:1.1rem;">→</div>
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.95rem;">
        <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">4. Gold SQL DW</div>
        <div style="margin:0.4rem 0;">{badge(health['storage_status'])}</div>
        <div style="font-family:JetBrains Mono,monospace;font-size:0.76rem;color:{theme['text']};">{len(hourly_df):,} KPIs · {health['dw_size_kb']} KB</div>
        <div style="font-size:0.72rem;color:{theme['muted']};margin-top:2px;">Last sync: {last_dw_ts}</div>
    </div>
</div>
""")

# Live Pipeline Operations with Timing & Feedback
st.html('<div class="sb-section">Live Pipeline Operations</div>')
b1, b2, b3 = st.columns(3)
with b1:
    if st.button("Simulate Burst (+40 Events)", width="stretch", type="primary"):
        t0 = time.perf_counter()
        with st.spinner("Running 5 simulation cycles + Batch ETL + Stream Alerts..."):
            r1 = subprocess.run([sys.executable, "src/simulator/iot_simulator.py", "--cycles", "5", "--interval", "1", "--mode", "local"], capture_output=True, text=True, check=False)
            r2 = subprocess.run([sys.executable, "src/batch_etl/batch_etl.py"], capture_output=True, text=True, check=False)
            r3 = subprocess.run([sys.executable, "src/streaming/stream_processor.py", "--mode", "local", "--replay"], capture_output=True, text=True, check=False)
        elapsed = time.perf_counter() - t0
        if r1.returncode == 0 and r2.returncode == 0 and r3.returncode == 0:
            st.session_state["op_feedback"] = ("ok", f"Burst completed in {elapsed:.2f}s (+40 events ingested, cleaned & evaluated).")
            st.rerun()
        else:
            st.error(r1.stderr or r2.stderr or r3.stderr or "Pipeline burst encountered an error.")

with b2:
    if st.button("Re-run Batch ETL & Alerts", width="stretch", type="secondary"):
        t0 = time.perf_counter()
        with st.spinner("Refreshing Silver/Gold layers & Alerts..."):
            r1 = subprocess.run([sys.executable, "src/batch_etl/batch_etl.py"], capture_output=True, text=True, check=False)
            r2 = subprocess.run([sys.executable, "src/streaming/stream_processor.py", "--mode", "local", "--replay"], capture_output=True, text=True, check=False)
        elapsed = time.perf_counter() - t0
        if r1.returncode == 0 and r2.returncode == 0:
            st.session_state["op_feedback"] = ("ok", f"Batch ETL & Stream Alerts completed in {elapsed:.2f}s.")
            st.rerun()
        else:
            st.error(r1.stderr or r2.stderr or "ETL execution failed.")

with b3:
    if st.button("Sync to SQL Server (SSMS)", width="stretch", type="secondary"):
        t0 = time.perf_counter()
        with st.spinner("Loading Star Schema into Microsoft SQL Server..."):
            res = subprocess.run([sys.executable, "src/batch_etl/load_sql_server.py"], capture_output=True, text=True, check=False)
        elapsed = time.perf_counter() - t0
        if res.returncode == 0:
            st.session_state["last_sql_sync"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            st.session_state["op_feedback"] = ("ok", f"SQL Server synced in {elapsed:.2f}s · {res.stdout.strip().splitlines()[-1]}")
            st.rerun()
        else:
            st.error(res.stderr.strip() or "SQL Server sync failed.")

if "op_feedback" in st.session_state:
    kind, msg = st.session_state.pop("op_feedback")
    if kind == "ok":
        st.success(msg)

# Enhanced Latency Chart with P50 / P95 & SLA Threshold (250 ms)
if not metrics_df.empty:
    lat_vals = metrics_df["latency_ms"].astype(float)
    p50 = float(np.percentile(lat_vals, 50))
    p95 = float(np.percentile(lat_vals, 95))
    max_lat = float(lat_vals.max())
    sla_ms = 250.0
    spikes = metrics_df[metrics_df["latency_ms"] > sla_ms]

    st.html('<div class="sb-section">Pipeline Latency Analytics (P50 / P95 · SLA Limit 250 ms)</div>')
    st.html(f"""
    <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:0.6rem;">
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.9rem;text-align:center;">
            <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;">P50 (Median)</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.15rem;font-weight:700;color:{theme['ok']};">{p50:.0f} ms</div>
        </div>
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.9rem;text-align:center;">
            <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;">P95 Latency</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.15rem;font-weight:700;color:{theme['warn']};">{p95:.0f} ms</div>
        </div>
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.9rem;text-align:center;">
            <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;">Peak Latency</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.15rem;font-weight:700;color:{theme['text']};">{max_lat:.0f} ms</div>
        </div>
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.9rem;text-align:center;">
            <div style="font-size:0.7rem;color:{theme['muted']};text-transform:uppercase;">SLA Spikes (&gt;250ms)</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.15rem;font-weight:700;color:{theme['crit'] if len(spikes) else theme['ok']};">{len(spikes)}</div>
        </div>
    </div>
    """)

    plot_m = metrics_df.copy()
    plot_m["window_lbl"] = plot_m["window_ts"].dt.strftime("%H:%M:%S")
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=plot_m["window_lbl"], y=plot_m["latency_ms"], name="Window Latency (ms)",
        mode="lines+markers", line=dict(color=theme["accent"], width=2.2, shape="spline"),
        fill="tozeroy", fillcolor="rgba(56,189,248,0.12)",
    ))
    if not spikes.empty:
        sp_lbl = spikes["window_ts"].dt.strftime("%H:%M:%S")
        fig.add_trace(go.Scatter(
            x=sp_lbl, y=spikes["latency_ms"], name="SLA Spike (>250ms)",
            mode="markers", marker=dict(size=9, color=theme["crit"], symbol="diamond"),
        ))
    fig.add_hline(y=p95, line_dash="dot", line_color=theme["warn"], annotation_text=f"P95 ({p95:.0f}ms)", annotation_font_color=theme["warn"])
    fig.add_hline(y=sla_ms, line_dash="dash", line_color=theme["crit"], annotation_text="SLA 250ms", annotation_font_color=theme["crit"])
    st.plotly_chart(style_chart(fig, theme, height=290), width="stretch")

# Upgraded Execution Logs Workbench
st.html('<div class="sb-section">Live Execution Logs Workbench</div>')
lc1, lc2, lc3 = st.columns([2, 1.1, 1.1])
with lc1:
    log_q = st.text_input("Search logs", placeholder="Filter log messages...", label_visibility="collapsed")
with lc2:
    log_sev = st.selectbox("Level", ["All Levels", "INFO", "WARNING", "ERROR"], label_visibility="collapsed")
with lc3:
    log_order = st.selectbox("Order", ["Newest First", "Oldest First"], label_visibility="collapsed")

t1, t2, t3 = st.tabs(["Simulator Log", "Batch ETL Log", "Stream Alerts Log"])


def show_log(path_str: str, key_prefix: str) -> None:
    p = Path(path_str)
    if not p.exists():
        st.info(f"`{path_str}` not found yet.")
        return
    full_text = p.read_text(encoding="utf-8")
    raw_lines = [ln for ln in full_text.splitlines() if "Starting Smart Building Simulator" not in ln]
    if log_sev != "All Levels":
        raw_lines = [ln for ln in raw_lines if f"| {log_sev}" in ln]
    if log_q.strip():
        raw_lines = [ln for ln in raw_lines if log_q.lower() in ln.lower()]

    shown = raw_lines[-20:][::-1] if log_order == "Newest First" else raw_lines[-20:]
    if not shown:
        st.info("No log entries match your current filter.")
    else:
        rows = []
        for ln in shown:
            parts = [x.strip() for x in ln.split("|", 2)]
            ts = parts[0][11:19] if len(parts) > 0 and len(parts[0]) >= 19 else ""
            lvl = parts[1] if len(parts) > 1 else "INFO"
            msg = parts[2] if len(parts) > 2 else ln
            col = theme["crit"] if "ERROR" in lvl else (theme["warn"] if "WARN" in lvl else theme["accent"])
            rows.append(
                f'<div style="display:flex;align-items:center;gap:12px;padding:0.5rem 0.85rem;border-bottom:1px solid {theme["border"]};font-size:0.8rem;">'
                f'<span style="font-family:JetBrains Mono,monospace;color:{theme["muted"]};min-width:66px;">{ts}</span>'
                f'<span style="color:{col};border:1px solid {col}55;background:{col}1A;padding:1px 8px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.68rem;font-weight:600;min-width:68px;text-align:center;">{lvl}</span>'
                f'<span style="color:{theme["text"]};font-family:JetBrains Mono,monospace;font-size:0.78rem;">{msg}</span></div>'
            )
        st.html(
            f'<div style="background:{theme["card"]};border:1px solid {theme["border"]};border-radius:12px;overflow:hidden;margin-bottom:0.6rem;">'
            + "".join(rows) + '</div>'
        )
    st.download_button(f"Download {p.name}", full_text.encode("utf-8"), file_name=p.name, mime="text/plain", key=f"dl_{key_prefix}")


with t1:
    show_log("logs/simulator.log", "sim")
with t2:
    show_log("logs/batch_etl.log", "etl")
with t3:
    show_log("logs/alerts.log", "alerts")