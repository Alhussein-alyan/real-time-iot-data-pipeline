import subprocess
import sys
import time

import plotly.graph_objects as go
import streamlit as st

from core import (
    get_pipeline_health,
    get_theme,
    inject_base_styles,
    load_all_data,
    load_config,
    load_latest_raw_json,
    render_floor_plan,
    render_live_feed,
    render_radial_gauges,
    style_chart,
)

if "theme_mode" not in st.session_state:
    st.session_state.theme_mode = "dark"
if "live_on" not in st.session_state:
    st.session_state.live_on = False
if "selected_zone" not in st.session_state:
    st.session_state.selected_zone = "HVAC Mechanical Room"

theme = get_theme(st.session_state.theme_mode)
inject_base_styles(theme)

config = load_config()
zone_cfg_map = {z["zone_name"]: z for z in config.get("zones", [])}
data = load_all_data()
readings_df = data["readings"]
alerts_df = data["alerts"]
metrics_df = data["metrics"]
raw_msgs = load_latest_raw_json(limit=12)
health = get_pipeline_health()

# Header
h1, h2, h3 = st.columns([4.0, 1.0, 1.1], vertical_alignment="center")
with h1:
    st_txt = "LIVE · AUTO-UPDATING" if st.session_state.live_on else "PAUSED · SNAPSHOT"
    st_col = theme["ok"] if st.session_state.live_on else theme["warn"]
    st.html(f"""
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:6px;">
        <span style="display:inline-flex;align-items:center;gap:6px;background:{theme['card']};border:1px solid {st_col}66;color:{st_col};padding:3px 11px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.72rem;font-weight:600;">● {st_txt}</span>
        <span style="font-family:JetBrains Mono,monospace;font-size:0.76rem;color:{theme['muted']};">Last event: {health['last_ingest']} · Config interval: {config['simulation']['interval_seconds']}s</span>
    </div>
    <div style="font-size:1.55rem;font-weight:700;color:{theme['text']};letter-spacing:-0.02em;">SMARTBUILD · Real-Time Building Intelligence</div>
    <div style="font-size:0.86rem;color:{theme['muted']};">Industrial IoT telemetry monitoring & real-time data pipeline observability</div>
    """)
with h2:
    t_label = "Light Mode" if st.session_state.theme_mode == "dark" else "Dark Mode"
    if st.button(t_label, width="stretch", type="secondary"):
        st.session_state.theme_mode = "light" if st.session_state.theme_mode == "dark" else "dark"
        st.rerun()
with h3:
    label = "Pause Live" if st.session_state.live_on else "Resume Live"
    if st.button(label, width="stretch", type="primary"):
        st.session_state.live_on = not st.session_state.live_on
        st.rerun()

if readings_df.empty:
    st.warning("No telemetry data yet. Run the simulator and Batch ETL first.")
    st.stop()

# 01 — System Performance (with real historical comparisons)
active_dev = readings_df["sensor_id"].nunique()
total_dev = sum(len(z["sensors"]) for z in config["zones"])

if not metrics_df.empty:
    curr_eps = float(metrics_df["events_per_sec"].iloc[-1])
    avg_eps = float(metrics_df["events_per_sec"].mean())
    eps_delta = curr_eps - avg_eps
    eps_cmp = f"{eps_delta:+.1f}/s vs session avg ({avg_eps:.1f}/s)"

    curr_lat = float(metrics_df["latency_ms"].iloc[-1])
    avg_lat = float(metrics_df["latency_ms"].mean())
    lat_delta = curr_lat - avg_lat
    lat_cmp = f"{lat_delta:+.0f} ms vs session avg ({avg_lat:.0f} ms)"
else:
    curr_eps, eps_cmp = 1.6, "Baseline 8 sensors / 5s"
    curr_lat, lat_cmp = 130.0, "No historical windows yet"

st.html('<div class="sb-section">01 — System Performance</div>')
st.html(f"""
<div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:14px;padding:1.05rem 1.5rem;">
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:1rem;text-align:center;">
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.75rem;font-weight:700;color:{theme['ok']};">{active_dev}/{total_dev}</div>
            <div style="font-size:0.78rem;color:{theme['text']};">Devices Online</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:0.72rem;color:{theme['muted']};margin-top:2px;">{len(readings_df):,} total readings ingested</div>
        </div>
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.75rem;font-weight:700;color:{theme['accent']};">{curr_eps:.1f}/s</div>
            <div style="font-size:0.78rem;color:{theme['text']};">Latest Window Throughput</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:0.72rem;color:{theme['muted']};margin-top:2px;">{eps_cmp}</div>
        </div>
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.75rem;font-weight:700;color:{theme['text']};">{curr_lat:.0f} ms</div>
            <div style="font-size:0.78rem;color:{theme['text']};">Latest Pipeline Latency</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:0.72rem;color:{theme['muted']};margin-top:2px;">{lat_cmp}</div>
        </div>
    </div>
</div>
""")

# 02 — Building Digital Twin (100% consistent live status derived strictly from latest per-sensor readings)
st.html('<div class="sb-section">02 — Building Digital Twin & Live Zone Gauges</div>')

zone_names = ["Open Workspace", "Conference Hall", "Server Room", "HVAC Mechanical Room"]
zone_metrics = {}
for z in zone_names:
    zdf = readings_df[readings_df["zone_name"] == z]
    z_latest = zdf.sort_values("event_timestamp", ascending=False).drop_duplicates(subset=["sensor_id"])
    z_alerts = alerts_df[alerts_df["zone_name"] == z] if not alerts_df.empty else alerts_df
    z_cfg = zone_cfg_map.get(z, {})
    th = z_cfg.get("thresholds", {"temp_max": 28.0, "humidity_max": 65.0})

    active_rows = z_latest[z_latest["is_anomaly"] == 1] if not z_latest.empty else z_latest
    if not active_rows.empty:
        reasons = [f"{r['sensor_id']}: {r['anomaly_reason']}" for _, r in active_rows.iterrows()]
        is_crit = any(
            (r["criticality"] == "HIGH") or ("OVERHEAT" in str(r["anomaly_reason"])) or ("OVERLOAD" in str(r["anomaly_reason"]))
            for _, r in active_rows.iterrows()
        )
        z_status = "CRITICAL" if is_crit else "WARNING"
        status_reason = " | ".join(reasons)
    else:
        z_status = "NORMAL"
        status_reason = "All sensors within configured SLA thresholds"

    last_upd = z_latest["event_timestamp"].max().strftime("%H:%M:%S UTC") if not z_latest.empty else "N/A"
    latest_alert_msg = z_alerts.iloc[0]["message"] if not z_alerts.empty else "No alerts logged for this zone"

    zone_metrics[z] = {
        "temp": float(z_latest["temperature_c"].mean()) if not z_latest.empty else 0.0,
        "hum": float(z_latest["humidity_pct"].mean()) if not z_latest.empty else 0.0,
        "co2": float(z_latest["co2_ppm"].mean()) if not z_latest.empty else 0.0,
        "power": float(z_latest["power_kw"].mean()) if not z_latest.empty else 0.0,
        "devices": sorted(zdf["sensor_id"].unique().tolist()),
        "active_alerts": len(active_rows),
        "historical_alerts": len(z_alerts),
        "status": z_status,
        "reason": status_reason,
        "last_update": last_upd,
        "latest_alert": latest_alert_msg,
        "temp_max": float(th["temp_max"]),
        "hum_max": float(th["humidity_max"]),
    }

sel = st.session_state.selected_zone
zm = zone_metrics[sel]

bp_col, right_col = st.columns([1.85, 1.15], gap="medium")
with bp_col:
    render_floor_plan(zone_metrics, sel, theme)
    b1, b2, b3, b4 = st.columns(4)
    for col, zname in zip([b1, b2, b3, b4], zone_names):
        short = "HVAC Room" if "HVAC" in zname else zname
        if col.button(short, width="stretch", type="primary" if sel == zname else "secondary"):
            st.session_state.selected_zone = zname
            st.rerun()

with right_col:
    render_radial_gauges(zm["temp"], zm["hum"], theme, temp_max=zm["temp_max"], hum_max=zm["hum_max"])
    sc = theme["crit"] if zm["status"] == "CRITICAL" else (theme["warn"] if zm["status"] == "WARNING" else theme["ok"])
    st.html(f"""
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:14px;padding:1rem 1.2rem;margin-top:6px;">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:0.55rem;">
            <div>
                <div style="font-size:0.98rem;font-weight:700;color:{theme['text']};">{sel}</div>
                <div style="font-family:JetBrains Mono,monospace;font-size:0.7rem;color:{theme['muted']};">Updated: {zm['last_update']}</div>
            </div>
            <span style="color:{sc};border:1px solid {sc}55;background:{sc}22;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">{zm['status']}</span>
        </div>
        <div style="background:{theme['card_alt']};border-left:3px solid {sc};border-radius:6px;padding:0.45rem 0.65rem;font-size:0.76rem;color:{theme['text']};margin-bottom:0.65rem;">
            <b>Status Reason:</b> {zm['reason']}
        </div>
        <div style="display:flex;justify-content:space-between;padding:0.38rem 0;border-bottom:1px solid {theme['border']};font-size:0.82rem;"><span style="color:{theme['muted']};">CO2 Air Quality</span><span style="font-family:JetBrains Mono,monospace;color:{theme['text']};font-weight:600;">{zm['co2']:.0f} ppm</span></div>
        <div style="display:flex;justify-content:space-between;padding:0.38rem 0;border-bottom:1px solid {theme['border']};font-size:0.82rem;"><span style="color:{theme['muted']};">Avg Energy Draw</span><span style="font-family:JetBrains Mono,monospace;color:{theme['warn']};font-weight:600;">{zm['power']:.1f} kW</span></div>
        <div style="display:flex;justify-content:space-between;padding:0.38rem 0;border-bottom:1px solid {theme['border']};font-size:0.82rem;"><span style="color:{theme['muted']};">Connected Sensors</span><span style="font-family:JetBrains Mono,monospace;color:{theme['text']};font-size:0.75rem;">{', '.join(zm['devices'])}</span></div>
        <div style="display:flex;justify-content:space-between;padding:0.42rem 0 0 0;font-size:0.82rem;"><span style="color:{theme['muted']};">Alerts (Active / Historical)</span><span style="font-family:JetBrains Mono,monospace;color:{sc};font-weight:600;">{zm['active_alerts']} active · {zm['historical_alerts']} total</span></div>
    </div>
    """)

# 03 — Dual-Story Charts (with SLA Threshold Line + Highlighted Anomalies)
st.html('<div class="sb-section">03 — Environmental Trends vs Streaming Throughput</div>')
c1, c2 = st.columns(2, gap="medium")
with c1:
    st.html(f'<div class="sb-chart-title">Temperature Trend · {sel} (SLA Max: {zm["temp_max"]:.0f}°C)</div>')
    z_all = readings_df[readings_df["zone_name"] == sel].sort_values("event_timestamp")
    z_tr = z_all.groupby("event_timestamp", as_index=False)["temperature_c"].mean()
    z_anom = z_all[z_all["is_anomaly"] == 1]

    fig1 = go.Figure()
    fig1.add_trace(go.Scatter(
        x=z_tr["event_timestamp"], y=z_tr["temperature_c"], name="Zone Avg (°C)",
        mode="lines+markers", line=dict(color=theme["mint"], width=2.4, shape="spline"),
        fill="tozeroy", fillcolor="rgba(45,212,191,0.12)", marker=dict(size=4, color=theme["mint"]),
    ))
    if not z_anom.empty:
        fig1.add_trace(go.Scatter(
            x=z_anom["event_timestamp"], y=z_anom["temperature_c"], name="Anomaly Point",
            mode="markers", marker=dict(size=9, color=theme["crit"], symbol="diamond"),
            text=z_anom["anomaly_reason"], hovertemplate="%{x}<br>%{y}°C<br>%{text}<extra></extra>",
        ))
    fig1.add_hline(y=zm["temp_max"], line_dash="dash", line_color=theme["crit"], annotation_text=f"SLA {zm['temp_max']:.0f}°C", annotation_font_color=theme["crit"])
    st.plotly_chart(style_chart(fig1, theme), width="stretch")

with c2:
    st.html('<div class="sb-chart-title">Streaming Throughput · Incoming vs Clean Processed Events</div>')
    if not metrics_df.empty:
        fig2 = go.Figure()
        fig2.add_trace(go.Scatter(
            x=metrics_df["window_ts"], y=metrics_df["incoming_events"], name="Incoming",
            mode="lines+markers", line=dict(color=theme["accent"], width=2.4, shape="spline"),
            fill="tozeroy", fillcolor="rgba(56,189,248,0.12)",
        ))
        fig2.add_trace(go.Scatter(
            x=metrics_df["window_ts"], y=metrics_df["processed_events"], name="Processed (Valid)",
            mode="lines+markers", line=dict(color=theme["ok"], width=2.4, shape="spline"),
        ))
        st.plotly_chart(style_chart(fig2, theme), width="stretch")
    else:
        st.info("Run batch_etl.py to generate streaming throughput metrics.")

# 04 — Recent Alerts + Live Event Stream
st.html('<div class="sb-section">04 — Recent Alerts & Live Event Stream</div>')
a_col, f_col = st.columns([1.15, 1.85], gap="medium")
with a_col:
    if alerts_df.empty:
        st.success("All sensors operating within SLA limits.")
    else:
        cards_html = []
        for _, r in alerts_df.head(4).iterrows():
            ac = theme["crit"] if r["severity"] == "CRITICAL" else theme["warn"]
            cards_html.append(
                f'<div style="background:{theme["card"]};border:1px solid {theme["border"]};border-left:4px solid {ac};border-radius:10px;padding:0.7rem 0.9rem;margin-bottom:0.55rem;">'
                f'<div style="display:flex;justify-content:space-between;align-items:center;">'
                f'<span style="color:{ac};font-family:JetBrains Mono,monospace;font-size:0.72rem;font-weight:700;">{r["severity"]} · {r["alert_type"]}</span>'
                f'<span style="color:{theme["muted"]};font-family:JetBrains Mono,monospace;font-size:0.7rem;">{str(r["alert_timestamp"])[11:19]}</span></div>'
                f'<div style="color:{theme["text"]};font-size:0.81rem;margin-top:4px;">{r["sensor_id"]} · {r["message"]}</div></div>'
            )
        st.html("".join(cards_html))

with f_col:
    render_live_feed(raw_msgs, theme)

if st.session_state.live_on:
    time.sleep(2)
    subprocess.run([sys.executable, "src/simulator/iot_simulator.py", "--cycles", "1", "--interval", "0", "--mode", "local"], check=False)
    subprocess.run([sys.executable, "src/batch_etl/batch_etl.py"], check=False)
    subprocess.run([sys.executable, "src/streaming/stream_processor.py", "--mode", "local", "--replay"], check=False)
    st.rerun()