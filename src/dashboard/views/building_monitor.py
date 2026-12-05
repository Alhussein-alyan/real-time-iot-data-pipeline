from datetime import timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from core import get_theme, inject_base_styles, load_all_data, load_config, style_chart

theme = get_theme(st.session_state.get("theme_mode", "dark"))
inject_base_styles(theme)

st.html(f"""
<div style="font-size:1.5rem;font-weight:700;color:{theme['text']};letter-spacing:-0.02em;">Building Monitor & Device Fleet</div>
<div style="font-size:0.86rem;color:{theme['muted']};margin-bottom:0.8rem;">Zone-level environmental monitoring, accurate power telemetry, and per-device diagnostics</div>
""")

config = load_config()
interval_s = config.get("simulation", {}).get("interval_seconds", 5)
zone_th_map = {z["zone_name"]: z["thresholds"] for z in config.get("zones", [])}
expected_devices = {s for z in config.get("zones", []) for s in z["sensors"]}

data = load_all_data()
readings_df = data["readings"]
alerts_df = data["alerts"]

if readings_df.empty:
    st.warning("No telemetry data available yet.")
    st.stop()

# Global Filters (consistently applied to Summary, Charts, and Device Table)
f1, f2, f3 = st.columns(3)
with f1:
    zones = sorted(readings_df["zone_name"].dropna().unique().tolist())
    sel_zones = st.multiselect("Zone", zones, default=zones)
with f2:
    devs = ["All Devices"] + sorted(readings_df[readings_df["zone_name"].isin(sel_zones)]["sensor_id"].unique().tolist())
    sel_dev = st.selectbox("Device ID", devs)
with f3:
    win = st.selectbox("Time Window", ["All Data", "Last 15 Minutes", "Last 1 Hour", "Last 24 Hours"])

df = readings_df[readings_df["zone_name"].isin(sel_zones)].copy()
if sel_dev != "All Devices":
    df = df[df["sensor_id"] == sel_dev]

if df.empty:
    st.info("No readings match the selected filters.")
    st.stop()

max_ts = df["event_timestamp"].max()
if win == "Last 15 Minutes":
    df = df[df["event_timestamp"] >= max_ts - timedelta(minutes=15)]
elif win == "Last 1 Hour":
    df = df[df["event_timestamp"] >= max_ts - timedelta(hours=1)]
elif win == "Last 24 Hours":
    df = df[df["event_timestamp"] >= max_ts - timedelta(hours=24)]

latest = df.sort_values("event_timestamp", ascending=False).drop_duplicates(subset=["sensor_id"]).copy()
online_normal = int((latest["is_anomaly"] == 0).sum())
online_alert = int((latest["is_anomaly"] == 1).sum())
offline_cnt = max(0, len(expected_devices) - len(latest)) if sel_dev == "All Devices" and len(sel_zones) == len(zones) else 0

# Compact Device Fleet Summary
st.html(f"""
<div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.85rem 1.4rem;margin:0.5rem 0 1rem 0;">
    <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:1rem;text-align:center;">
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['ok']};">{online_normal}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Online · Normal</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['crit']};">{online_alert}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Online · Active Alert</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['muted']};">{offline_cnt}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Offline Devices</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['accent']};">{df['zone_name'].nunique()}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Monitored Zones</div></div>
    </div>
</div>
""")

ZONE_COLORS = {
    "HVAC Mechanical Room": "#38BDF8",
    "Server Room": "#818CF8",
    "Open Workspace": "#2DD4BF",
    "Conference Hall": "#F59E0B",
}

c1, c2 = st.columns(2, gap="medium")
with c1:
    st.html('<div class="sb-chart-title">Humidity Over Time (% RH) · Comfort Limit 65%</div>')
    hum_sorted = df.sort_values("event_timestamp")
    fig_h = px.line(
        hum_sorted, x="event_timestamp", y="humidity_pct", color="zone_name",
        color_discrete_map=ZONE_COLORS,
        hover_data=["sensor_id", "anomaly_reason"],
        labels={"event_timestamp": "", "humidity_pct": "% RH", "zone_name": "Zone"},
    )
    fig_h.update_traces(line=dict(width=2, shape="spline"))
    hum_anoms = hum_sorted[hum_sorted["anomaly_reason"].str.contains("HUMIDITY", na=False)]
    if not hum_anoms.empty:
        fig_h.add_trace(go.Scatter(
            x=hum_anoms["event_timestamp"], y=hum_anoms["humidity_pct"], name="Humidity Breach",
            mode="markers", marker=dict(size=8, color=theme["crit"], symbol="diamond"),
            text=hum_anoms["sensor_id"], hovertemplate="%{text}<br>%{y:.1f}% RH<extra>HUMIDITY_BREACH</extra>",
        ))
    fig_h.add_hline(y=65.0, line_dash="dash", line_color=theme["warn"], annotation_text="65% Max", annotation_font_color=theme["warn"])
    st.plotly_chart(style_chart(fig_h, theme, height=320), width="stretch")

with c2:
    st.html('<div class="sb-chart-title">Average Power Demand by Zone (kW) · Hover for Est. kWh</div>')
    pwr = df.groupby("zone_name", as_index=False).agg(
        avg_kw=("power_kw", "mean"),
        est_kwh=("power_kw", lambda s: s.sum() * (interval_s / 3600.0)),
        readings=("event_id", "count"),
    )
    pwr["avg_kw"] = pwr["avg_kw"].round(2)
    pwr["est_kwh"] = pwr["est_kwh"].round(3)
    fig_p = px.bar(
        pwr, x="zone_name", y="avg_kw", color="zone_name", text_auto=".1f",
        color_discrete_map=ZONE_COLORS,
        hover_data={"est_kwh": ":.3f", "readings": True},
        labels={"zone_name": "", "avg_kw": "Avg Power (kW)", "est_kwh": "Est. Energy (kWh)"},
    )
    fig_p.update_layout(showlegend=False)
    st.plotly_chart(style_chart(fig_p, theme, height=320), width="stretch")

# Interactive Device Fleet Table + Diagnostics
st.html('<div class="sb-section">Connected IoT Devices Fleet (Click any row for Diagnostics)</div>')
tf1, tf2, tf3 = st.columns([2, 1.2, 1.2])
with tf1:
    dev_search = st.text_input("Search devices", placeholder="Filter by Device ID, Zone, or Violation...", label_visibility="collapsed")
with tf2:
    st_filter = st.selectbox("Status", ["All Statuses", "ONLINE · ALERT", "ONLINE · NORMAL"], label_visibility="collapsed")
with tf3:
    sort_opt = st.selectbox("Sort", ["Alerts First", "Device ID", "Highest Temp", "Highest Power"], label_visibility="collapsed")

latest["Status"] = latest.apply(lambda r: "ONLINE · ALERT" if int(r["is_anomaly"]) == 1 else "ONLINE · NORMAL", axis=1)
latest["Location"] = latest["zone_name"] + " · Floor " + latest["floor"].astype(str)
latest["Last Seen"] = latest["event_timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")
latest["Violation"] = latest.apply(lambda r: r["anomaly_reason"] if int(r["is_anomaly"]) == 1 else "Within SLA", axis=1)

if dev_search.strip():
    q = dev_search.lower()
    latest = latest[
        latest["sensor_id"].str.lower().str.contains(q)
        | latest["zone_name"].str.lower().str.contains(q)
        | latest["Violation"].str.lower().str.contains(q)
    ]
if st_filter != "All Statuses":
    latest = latest[latest["Status"] == st_filter]

if sort_opt == "Alerts First":
    latest = latest.sort_values(["is_anomaly", "sensor_id"], ascending=[False, True])
elif sort_opt == "Highest Temp":
    latest = latest.sort_values("temperature_c", ascending=False)
elif sort_opt == "Highest Power":
    latest = latest.sort_values("power_kw", ascending=False)
else:
    latest = latest.sort_values("sensor_id")

disp_df = latest[[
    "sensor_id", "Location", "temperature_c", "humidity_pct", "co2_ppm", "power_kw", "Last Seen", "Status", "Violation"
]].rename(columns={
    "sensor_id": "Device ID",
    "temperature_c": "Temp (°C)",
    "humidity_pct": "Humidity (%)",
    "co2_ppm": "CO2 (ppm)",
    "power_kw": "Power (kW)",
})

sel_row = st.dataframe(disp_df, width="stretch", hide_index=True, on_select="rerun", selection_mode="single-row")
st.download_button("Export Filtered Devices (CSV)", disp_df.to_csv(index=False).encode("utf-8"), "smartbuild_devices.csv", "text/csv")

# Device Diagnostics Panel
if not latest.empty:
    picked_rows = sel_row.selection.rows if sel_row and sel_row.selection else []
    picked_idx = picked_rows[0] if picked_rows else 0
    dev_row = latest.iloc[min(picked_idx, len(latest) - 1)]
    did = dev_row["sensor_id"]
    th = zone_th_map.get(dev_row["zone_name"], {})
    is_al = int(dev_row["is_anomaly"]) == 1
    sc = theme["crit"] if is_al else theme["ok"]

    st.html(f'<div class="sb-section">Device Diagnostics · {did}</div>')
    st.html(f"""
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-left:4px solid {sc};border-radius:12px;padding:1rem 1.25rem;margin-bottom:0.8rem;">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:0.5rem;">
            <div>
                <span style="font-family:JetBrains Mono,monospace;color:{theme['accent']};font-weight:700;font-size:1rem;">{did}</span>
                <span style="color:{theme['text']};margin-left:8px;font-weight:600;">{dev_row['Location']}</span>
            </div>
            <span style="color:{sc};border:1px solid {sc}55;background:{sc}1A;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">{dev_row['Status']}</span>
        </div>
        <div style="font-size:0.82rem;color:{theme['text']};margin-bottom:0.5rem;">
            <b>Active Diagnostic:</b> {dev_row['Violation']} · <b>Temp SLA:</b> {th.get('temp_min','-')}–{th.get('temp_max','-')}°C · <b>Humidity SLA:</b> {th.get('humidity_min','-')}–{th.get('humidity_max','-')}% · <b>CO2 Max:</b> {th.get('co2_max','-')} ppm · <b>Power Max:</b> {th.get('power_max','-')} kW
        </div>
        <div style="font-family:JetBrains Mono,monospace;font-size:0.74rem;color:{theme['muted']};">
            Last telemetry: {dev_row['Last Seen']} · Temp Z-Score: {dev_row['temp_zscore']} · HVAC: {dev_row['hvac_status']}
        </div>
    </div>
    """)

    dev_hist = df[df["sensor_id"] == did].sort_values("event_timestamp", ascending=False).head(10)
    st.dataframe(
        dev_hist[["event_timestamp", "temperature_c", "humidity_pct", "co2_ppm", "power_kw", "occupancy_count", "anomaly_reason"]],
        width="stretch",
        hide_index=True,
    )
