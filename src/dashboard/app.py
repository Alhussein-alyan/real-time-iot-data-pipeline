from datetime import datetime, timezone

import streamlit as st

from core import get_pipeline_health, get_theme, load_all_data

st.set_page_config(page_title="SmartBuild · Real-Time Building Intelligence", layout="wide")

if "theme_mode" not in st.session_state:
    st.session_state.theme_mode = "dark"
if "live_on" not in st.session_state:
    st.session_state.live_on = False
if "global_time_scope" not in st.session_state:
    st.session_state.global_time_scope = "All Data"

pages = [
    st.Page("views/overview.py", title="Overview", default=True),
    st.Page("views/building_monitor.py", title="Building Monitor"),
    st.Page("views/pipeline_observability.py", title="Pipeline Observability"),
    st.Page("views/pipeline_runs.py", title="Pipeline Runs"),
    st.Page("views/alerts_center.py", title="Alerts Center"),
    st.Page("views/data_explorer.py", title="Data Explorer"),
]

pg = st.navigation(pages)

with st.sidebar:
    st.markdown("<div style='height:8px'></div>", unsafe_allow_html=True)
    st.selectbox(
        "Global Time Scope (All Pages)",
        ["All Data", "Last 15 Minutes", "Last 1 Hour", "Last 24 Hours"],
        key="global_time_scope",
    )
    st.markdown("""
    <div style="padding-top:0.7rem;margin-top:0.6rem;border-top:1px solid rgba(148,163,184,0.16);
                font-family:monospace;font-size:0.72rem;color:#64748b;">
        SMARTBUILD HQ · v2.1<br>DEPI Microsoft Data Engineer
    </div>
    """, unsafe_allow_html=True)

# Global Top System Status Bar (visible across all 6 pages)
theme = get_theme(st.session_state.theme_mode)
health = get_pipeline_health()
data = load_all_data()
readings_df = data["readings"]

active_alerts_now = 0
freshness_txt = "NO DATA"
if not readings_df.empty:
    latest_per_dev = readings_df.sort_values("event_timestamp", ascending=False).drop_duplicates(subset=["sensor_id"])
    active_alerts_now = int((latest_per_dev["is_anomaly"] == 1).sum())
    max_ts = readings_df["event_timestamp"].max().to_pydatetime().replace(tzinfo=timezone.utc)
    age_s = max(0, int((datetime.now(timezone.utc) - max_ts).total_seconds()))
    freshness_txt = f"FRESH ({age_s}s)" if age_s < 120 else (f"DELAYED ({age_s // 60}m)" if age_s < 3600 else f"STALE ({age_s // 3600}h)")

sys_ok = health["etl_status"] == "HEALTHY" and health["storage_status"] == "HEALTHY"
sys_col = theme["ok"] if sys_ok else theme["warn"]
live_col = theme["ok"] if st.session_state.live_on else theme["warn"]
al_col = theme["crit"] if active_alerts_now > 0 else theme["ok"]

st.html(f"""
<div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:10px;
            background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;
            padding:0.45rem 1rem;margin-bottom:0.85rem;font-family:JetBrains Mono,monospace;font-size:0.72rem;">
    <div style="display:flex;align-items:center;gap:14px;">
        <span style="color:{sys_col};font-weight:700;">● SYSTEM {'HEALTHY' if sys_ok else 'DEGRADED'}</span>
        <span style="color:{live_col};font-weight:600;">{'● LIVE' if st.session_state.live_on else '● PAUSED'}</span>
        <span style="color:{theme['muted']};">Broker: <b style="color:{theme['text']};">{health['mode']}</b></span>
    </div>
    <div style="display:flex;align-items:center;gap:14px;">
        <span style="color:{theme['muted']};">Scope: <b style="color:{theme['accent']};">{st.session_state.global_time_scope}</b></span>
        <span style="color:{theme['muted']};">Last Update: <b style="color:{theme['text']};">{health['last_ingest']}</b> ({freshness_txt})</span>
        <span style="color:{al_col};font-weight:700;">Active Alerts: {active_alerts_now}</span>
    </div>
</div>
""")

pg.run()
