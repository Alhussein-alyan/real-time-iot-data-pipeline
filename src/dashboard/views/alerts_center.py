import math
from datetime import timedelta

import pandas as pd
import plotly.express as px
import streamlit as st

from core import get_theme, inject_base_styles, load_all_data, style_chart

theme = get_theme(st.session_state.get("theme_mode", "dark"))
inject_base_styles(theme)

st.html(f"""
<div style="font-size:1.5rem;font-weight:700;color:{theme['text']};letter-spacing:-0.02em;">Alerts & Anomalies Investigation Center</div>
<div style="font-size:0.86rem;color:{theme['muted']};margin-bottom:0.8rem;">Incident grouping, live vs. historical breach tracking, and traceable SLA audit investigation</div>
""")

data = load_all_data()
alerts_df = data["alerts"]
readings_df = data["readings"]

if alerts_df.empty:
    st.success("No alerts recorded. All sensors are operating within configured SLA thresholds.")
    st.stop()

alerts_df = alerts_df.copy()
alerts_df["alert_dt"] = pd.to_datetime(alerts_df["alert_timestamp"], utc=True, errors="coerce")

# Identify devices currently in active anomaly state from latest telemetry
active_anomaly_devices = set()
if not readings_df.empty:
    latest_dev = readings_df.sort_values("event_timestamp", ascending=False).drop_duplicates(subset=["sensor_id"])
    active_anomaly_devices = set(latest_dev[latest_dev["is_anomaly"] == 1]["sensor_id"].tolist())

# Unified Global Filters
r1c1, r1c2, r1c3 = st.columns(3)
with r1c1:
    sevs = sorted(alerts_df["severity"].unique().tolist())
    sel_sev = st.multiselect("Severity", sevs, default=sevs)
with r1c2:
    types = sorted(alerts_df["alert_type"].unique().tolist())
    sel_types = st.multiselect("Alert Type", types, default=types)
with r1c3:
    zones = sorted(alerts_df["zone_name"].dropna().unique().tolist())
    sel_zones = st.multiselect("Zone", zones, default=zones)

r2c1, r2c2, r2c3 = st.columns([1.2, 1.2, 1.6])
with r2c1:
    devs = ["All Devices"] + sorted(alerts_df["sensor_id"].unique().tolist())
    sel_dev = st.selectbox("Device ID", devs)
with r2c2:
    win = st.selectbox("Time Window", ["All Data", "Last 15 Minutes", "Last 1 Hour", "Last 24 Hours"])
with r2c3:
    search_q = st.text_input("Search Alerts", placeholder="Search message, event ID, sensor, or zone...")

df = alerts_df[
    alerts_df["severity"].isin(sel_sev)
    & alerts_df["alert_type"].isin(sel_types)
    & alerts_df["zone_name"].isin(sel_zones)
].copy()

if sel_dev != "All Devices":
    df = df[df["sensor_id"] == sel_dev]

if not df.empty and df["alert_dt"].notna().any():
    max_dt = df["alert_dt"].max()
    if win == "Last 15 Minutes":
        df = df[df["alert_dt"] >= max_dt - timedelta(minutes=15)]
    elif win == "Last 1 Hour":
        df = df[df["alert_dt"] >= max_dt - timedelta(hours=1)]
    elif win == "Last 24 Hours":
        df = df[df["alert_dt"] >= max_dt - timedelta(hours=24)]

if search_q.strip():
    q = search_q.lower()
    df = df[
        df["message"].str.lower().str.contains(q, na=False)
        | df["sensor_id"].str.lower().str.contains(q, na=False)
        | df["zone_name"].str.lower().str.contains(q, na=False)
        | df["event_id"].str.lower().str.contains(q, na=False)
        | df["alert_type"].str.lower().str.contains(q, na=False)
    ]

if df.empty:
    st.warning("No alerts match your current filter criteria.")
    st.stop()

df["live_state"] = df["sensor_id"].apply(lambda s: "ACTIVE BREACH" if s in active_anomaly_devices else "AUTO-CLEARED")

total_hist = len(df)
active_dev_cnt = len(set(df["sensor_id"].unique()) & active_anomaly_devices)
crit_cnt = int((df["severity"] == "CRITICAL").sum())
warn_cnt = int((df["severity"] == "WARNING").sum())
crit_pct = (crit_cnt / total_hist * 100) if total_hist else 0.0
warn_pct = (warn_cnt / total_hist * 100) if total_hist else 0.0
top_dev = df["sensor_id"].value_counts().index[0]
top_dev_cnt = int(df["sensor_id"].value_counts().iloc[0])

# Enhanced Alert Summary Strip
st.html(f"""
<div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:14px;padding:1rem 1.4rem;margin:0.6rem 0 1rem 0;">
    <div style="display:grid;grid-template-columns:repeat(5,1fr);gap:1rem;text-align:center;">
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.55rem;font-weight:700;color:{theme['crit'] if active_dev_cnt else theme['ok']};">{active_dev_cnt}</div>
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Active Breaching Devices</div>
        </div>
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.55rem;font-weight:700;color:{theme['accent']};">{total_hist}</div>
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Historical Logged Alerts</div>
        </div>
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.55rem;font-weight:700;color:{theme['crit']};">{crit_cnt}</div>
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Critical ({crit_pct:.0f}%)</div>
        </div>
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.55rem;font-weight:700;color:{theme['warn']};">{warn_cnt}</div>
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Warning ({warn_pct:.0f}%)</div>
        </div>
        <div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:{theme['text']};">{top_dev}</div>
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Most Affected ({top_dev_cnt} alerts)</div>
        </div>
    </div>
</div>
""")

# Grouped Incidents Table (aggregates repeated Device + Alert Type occurrences)
st.html('<div class="sb-section">Grouped Incidents (Repeated Events Consolidated)</div>')
inc_df = (
    df.groupby(["sensor_id", "zone_name", "alert_type", "severity", "live_state"], as_index=False)
    .agg(
        occurrences=("event_id", "count"),
        peak_value=("metric_value", "max"),
        threshold=("threshold_value", "first"),
        last_seen=("alert_timestamp", "max"),
    )
    .sort_values(["live_state", "occurrences"], ascending=[True, False])
)
inc_df["last_seen"] = inc_df["last_seen"].astype(str).str.replace("T", " ").str.split("+").str[0].str[:19]
st.dataframe(
    inc_df.rename(columns={
        "sensor_id": "Device ID",
        "zone_name": "Zone",
        "alert_type": "Incident Type",
        "severity": "Severity",
        "live_state": "Current State",
        "occurrences": "Occurrences",
        "peak_value": "Peak Value",
        "threshold": "SLA Limit",
        "last_seen": "Last Seen (UTC)",
    }),
    width="stretch",
    hide_index=True,
)

# Analytics Charts (Sorted + Percentages)
c1, c2 = st.columns(2, gap="medium")
with c1:
    st.html('<div class="sb-chart-title">Alerts by Type & Severity (Sorted with % Share)</div>')
    bt = df.groupby(["alert_type", "severity"], as_index=False).size()
    type_order = df["alert_type"].value_counts().index.tolist()
    bt["pct"] = (bt["size"] / total_hist * 100).round(1)
    bt["label"] = bt.apply(lambda r: f"{int(r['size'])} ({r['pct']}%)", axis=1)
    fig1 = px.bar(
        bt, x="alert_type", y="size", color="severity", text="label",
        category_orders={"alert_type": type_order},
        color_discrete_map={"CRITICAL": theme["crit"], "WARNING": theme["warn"]},
        labels={"alert_type": "", "size": "Alerts"},
    )
    fig1 = style_chart(fig1, theme, height=340)
    fig1.update_layout(margin=dict(l=16, r=16, t=36, b=95), legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1))
    st.plotly_chart(fig1, width="stretch")

with c2:
    st.html('<div class="sb-chart-title">Alerts per Device (Sorted Descending)</div>')
    bd = df.groupby(["sensor_id", "severity"], as_index=False).size()
    dev_order = df["sensor_id"].value_counts().index.tolist()
    bd["pct"] = (bd["size"] / total_hist * 100).round(1)
    bd["label"] = bd.apply(lambda r: f"{int(r['size'])} ({r['pct']}%)", axis=1)
    fig2 = px.bar(
        bd, x="sensor_id", y="size", color="severity", text="label",
        category_orders={"sensor_id": dev_order},
        color_discrete_map={"CRITICAL": theme["crit"], "WARNING": theme["warn"]},
        labels={"sensor_id": "", "size": "Alerts"},
    )
    fig2 = style_chart(fig2, theme, height=340)
    fig2.update_layout(margin=dict(l=16, r=16, t=36, b=70), legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1))
    st.plotly_chart(fig2, width="stretch")

# Full Alert Audit Log (Sortable, Paginated, Clickable Investigation)
st.html('<div class="sb-section">Full Alert Audit Log (Click any row to Investigate)</div>')
ac1, ac2 = st.columns([2, 1])
with ac1:
    sort_col = st.selectbox("Sort Audit Log", ["Newest First", "Oldest First", "Critical First", "Highest Metric Value"], label_visibility="collapsed")
with ac2:
    page_size = 10
    total_pages = max(1, math.ceil(len(df) / page_size))
    page_num = st.number_input("Page", min_value=1, max_value=total_pages, value=1, label_visibility="collapsed")

if sort_col == "Oldest First":
    audit_df = df.sort_values("alert_timestamp", ascending=True)
elif sort_col == "Critical First":
    audit_df = df.sort_values(["severity", "alert_timestamp"], ascending=[True, False])
elif sort_col == "Highest Metric Value":
    audit_df = df.sort_values("metric_value", ascending=False)
else:
    audit_df = df.sort_values("alert_timestamp", ascending=False)

start = (page_num - 1) * page_size
page_df = audit_df.iloc[start:start + page_size].copy()
page_df["Time (UTC)"] = page_df["alert_timestamp"].astype(str).str.replace("T", " ").str.split("+").str[0].str[:19]

disp_audit = page_df[[
    "Time (UTC)", "severity", "live_state", "alert_type", "sensor_id", "zone_name", "metric_value", "threshold_value", "message"
]].rename(columns={
    "severity": "Severity",
    "live_state": "State",
    "alert_type": "Alert Type",
    "sensor_id": "Device ID",
    "zone_name": "Zone",
    "metric_value": "Observed",
    "threshold_value": "SLA Limit",
    "message": "Message",
})

sel_audit = st.dataframe(disp_audit, width="stretch", hide_index=True, on_select="rerun", selection_mode="single-row")
st.download_button("Export Filtered Audit Log (CSV)", audit_df.to_csv(index=False).encode("utf-8"), "smartbuild_alerts_audit.csv", "text/csv")

# Clickable Alert Investigation Detail Card
picked = sel_audit.selection.rows if sel_audit and sel_audit.selection else []
idx = picked[0] if picked else 0
inv_row = page_df.iloc[min(idx, len(page_df) - 1)]
ac = theme["crit"] if inv_row["severity"] == "CRITICAL" else theme["warn"]
delta_val = float(inv_row["metric_value"]) - float(inv_row["threshold_value"])

st.html(f"""
<div style="background:{theme['card']};border:1px solid {theme['border']};border-left:4px solid {ac};border-radius:12px;padding:1rem 1.25rem;margin-top:0.75rem;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:0.45rem;">
        <div>
            <span style="color:{ac};font-family:JetBrains Mono,monospace;font-size:0.74rem;font-weight:700;">{inv_row['severity']} · {inv_row['alert_type']}</span>
            <span style="color:{theme['text']};margin-left:10px;font-weight:600;">{inv_row['sensor_id']} ({inv_row['zone_name']})</span>
        </div>
        <span style="font-family:JetBrains Mono,monospace;font-size:0.74rem;color:{theme['muted']};">{inv_row['Time (UTC)']} UTC · {inv_row['live_state']}</span>
    </div>
    <div style="font-size:0.86rem;color:{theme['text']};margin-bottom:0.45rem;">{inv_row['message']}</div>
    <div style="font-family:JetBrains Mono,monospace;font-size:0.76rem;color:{theme['muted']};">
        Observed: <b style="color:{theme['text']};">{inv_row['metric_value']}</b> · Configured Threshold: <b style="color:{theme['text']};">{inv_row['threshold_value']}</b> · Delta: <b style="color:{ac};">{delta_val:+.2f}</b> · event_id: {inv_row['event_id']}
    </div>
</div>
""")