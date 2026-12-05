import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from core import get_theme, inject_base_styles, style_chart

theme = get_theme(st.session_state.get("theme_mode", "dark"))
inject_base_styles(theme)

st.html(f"""
<div style="font-size:1.5rem;font-weight:700;color:{theme['text']};letter-spacing:-0.02em;">Pipeline Runs & Job History</div>
<div style="font-size:0.86rem;color:{theme['muted']};margin-bottom:0.8rem;">Airflow / ADF-style execution history parsed from real Batch ETL runs (Start/End time, duration, row counts & status)</div>
""")


def parse_etl_runs(log_path: Path = Path("logs/batch_etl.log")) -> pd.DataFrame:
    if not log_path.exists():
        return pd.DataFrame()

    runs = []
    cur = None
    run_idx = 0

    for line in log_path.read_text(encoding="utf-8").splitlines():
        parts = [p.strip() for p in line.split("|", 2)]
        if len(parts) < 3:
            continue
        ts_str, lvl, msg = parts[0], parts[1], parts[2]
        try:
            ts = datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue

        m_ext = re.search(r"Extracted (\d+) raw rows", msg)
        if m_ext:
            if cur is not None:
                runs.append(cur)
            run_idx += 1
            cur = {
                "run_id": f"RUN-ETL-{run_idx:04d}",
                "pipeline": "PL_SmartBuilding_Batch_ETL",
                "start_time": ts,
                "end_time": ts,
                "status": "RUNNING",
                "records_read": int(m_ext.group(1)),
                "records_written": 0,
                "records_rejected": 0,
                "nulls_imputed": 0,
                "retries": 0,
                "error_details": "None",
            }
            continue

        if cur is None:
            continue

        cur["end_time"] = ts
        m_imp = re.search(r"Imputed (\d+) null", msg)
        if m_imp:
            cur["nulls_imputed"] = int(m_imp.group(1))

        m_sil = re.search(r"clean_rows=(\d+)\s*\|\s*dupes_removed=(\d+)", msg)
        if m_sil:
            cur["records_written"] = int(m_sil.group(1))
            cur["records_rejected"] = int(m_sil.group(2))

        if "Loaded Star Schema" in msg:
            cur["status"] = "SUCCESS"

        if lvl == "ERROR":
            cur["status"] = "FAILED"
            cur["error_details"] = msg

    if cur is not None:
        runs.append(cur)

    if not runs:
        return pd.DataFrame()

    df = pd.DataFrame(runs)
    df["duration_s"] = (df["end_time"] - df["start_time"]).dt.total_seconds().clip(lower=0.1).round(2)
    df["start_str"] = df["start_time"].dt.strftime("%Y-%m-%d %H:%M:%S")
    df["end_str"] = df["end_time"].dt.strftime("%Y-%m-%d %H:%M:%S")
    return df.sort_values("start_time", ascending=False).reset_index(drop=True)


# Top Action Bar
act1, act2, act3 = st.columns([1.4, 1.4, 2.2])
with act1:
    if st.button("Trigger New ETL Run", width="stretch", type="primary"):
        with st.spinner("Executing PL_SmartBuilding_Batch_ETL..."):
            res = subprocess.run([sys.executable, "src/batch_etl/batch_etl.py"], capture_output=True, text=True, check=False)
        if res.returncode == 0:
            st.success("Batch ETL run completed and logged.")
            st.rerun()
        else:
            st.error(res.stderr or "ETL run failed.")
with act2:
    status_filter = st.selectbox("Status Filter", ["All Statuses", "SUCCESS", "FAILED", "RUNNING"], label_visibility="collapsed")
with act3:
    search_run = st.text_input("Search Runs", placeholder="Search by Run ID or Error Details...", label_visibility="collapsed")

runs_df = parse_etl_runs()
if runs_df.empty:
    st.info("No Batch ETL runs logged yet. Click 'Trigger New ETL Run' to execute the pipeline.")
    st.stop()

df = runs_df.copy()
if status_filter != "All Statuses":
    df = df[df["status"] == status_filter]
if search_run.strip():
    q = search_run.lower()
    df = df[df["run_id"].str.lower().str.contains(q) | df["error_details"].str.lower().str.contains(q)]

total_runs = len(df)
succ_runs = int((df["status"] == "SUCCESS").sum())
fail_runs = int((df["status"] == "FAILED").sum())
succ_rate = (succ_runs / total_runs * 100) if total_runs else 0.0
avg_dur = float(df["duration_s"].mean()) if total_runs else 0.0
last_written = int(df.iloc[0]["records_written"]) if total_runs else 0

# Summary KPI Strip
st.html(f"""
<div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.95rem 1.4rem;margin:0.5rem 0 1rem 0;">
    <div style="display:grid;grid-template-columns:repeat(5,1fr);gap:1rem;text-align:center;">
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.5rem;font-weight:700;color:{theme['accent']};">{total_runs}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Total Runs</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.5rem;font-weight:700;color:{theme['ok']};">{succ_rate:.0f}%</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Success Rate ({succ_runs}/{total_runs})</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.5rem;font-weight:700;color:{theme['crit'] if fail_runs else theme['ok']};">{fail_runs}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Failed Runs</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.5rem;font-weight:700;color:{theme['text']};">{avg_dur:.2f}s</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Avg Duration</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.5rem;font-weight:700;color:{theme['mint']};">{last_written:,}</div><div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;">Latest Rows Written</div></div>
    </div>
</div>
""")

# Airflow-style Run Duration & Volume Chart
c1, c2 = st.columns(2, gap="medium")
chron = df.sort_values("start_time").tail(20)
with c1:
    st.html('<div class="sb-chart-title">Run Execution Duration (seconds)</div>')
    colors = [theme["ok"] if s == "SUCCESS" else (theme["crit"] if s == "FAILED" else theme["warn"]) for s in chron["status"]]
    fig1 = go.Figure(go.Bar(x=chron["run_id"], y=chron["duration_s"], marker_color=colors, text=chron["duration_s"], textposition="outside"))
    st.plotly_chart(style_chart(fig1, theme, height=270), width="stretch")

with c2:
    st.html('<div class="sb-chart-title">Records Read vs Clean Written per Run</div>')
    fig2 = go.Figure()
    fig2.add_trace(go.Scatter(x=chron["run_id"], y=chron["records_read"], name="Read (Bronze)", mode="lines+markers", line=dict(color=theme["accent"], width=2.2)))
    fig2.add_trace(go.Scatter(x=chron["run_id"], y=chron["records_written"], name="Written (Silver/Gold)", mode="lines+markers", line=dict(color=theme["ok"], width=2.2)))
    st.plotly_chart(style_chart(fig2, theme, height=270), width="stretch")

# Interactive Job Runs Table
st.html('<div class="sb-section">Job Execution History (Click any Run for Details)</div>')
disp = df[[
    "run_id", "pipeline", "status", "start_str", "end_str", "duration_s",
    "records_read", "records_written", "records_rejected", "nulls_imputed"
]].rename(columns={
    "run_id": "Run ID",
    "pipeline": "Pipeline",
    "status": "Status",
    "start_str": "Start Time",
    "end_str": "End Time",
    "duration_s": "Duration (s)",
    "records_read": "Read",
    "records_written": "Written",
    "records_rejected": "Rejected/Dupes",
    "nulls_imputed": "Nulls Imputed",
})

sel = st.dataframe(disp, width="stretch", hide_index=True, on_select="rerun", selection_mode="single-row")
st.download_button("Export Job History (CSV)", disp.to_csv(index=False).encode("utf-8"), "smartbuild_pipeline_runs.csv", "text/csv")

if not df.empty:
    picked = sel.selection.rows if sel and sel.selection else []
    row = df.iloc[picked[0] if picked else 0]
    sc = theme["ok"] if row["status"] == "SUCCESS" else (theme["crit"] if row["status"] == "FAILED" else theme["warn"])
    st.html(f"""
    <div style="background:{theme['card']};border:1px solid {theme['border']};border-left:4px solid {sc};border-radius:12px;padding:1rem 1.25rem;margin-top:0.7rem;">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:0.45rem;">
            <div>
                <span style="font-family:JetBrains Mono,monospace;color:{theme['accent']};font-weight:700;font-size:1rem;">{row['run_id']}</span>
                <span style="color:{theme['text']};margin-left:8px;font-weight:600;">{row['pipeline']}</span>
            </div>
            <span style="color:{sc};border:1px solid {sc}55;background:{sc}1A;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">{row['status']}</span>
        </div>
        <div style="font-family:JetBrains Mono,monospace;font-size:0.78rem;color:{theme['muted']};line-height:1.7;">
            Start: <b style="color:{theme['text']};">{row['start_str']}</b> · End: <b style="color:{theme['text']};">{row['end_str']}</b> · Duration: <b style="color:{theme['text']};">{row['duration_s']}s</b><br>
            Records Read: <b style="color:{theme['accent']};">{row['records_read']:,}</b> · Written: <b style="color:{theme['ok']};">{row['records_written']:,}</b> · Dupes Rejected: <b>{row['records_rejected']}</b> · Nulls Imputed: <b style="color:{theme['warn']};">{row['nulls_imputed']}</b> · Retries: <b>{row['retries']}</b><br>
            Error Details: <b style="color:{theme['crit'] if row['status']=='FAILED' else theme['muted']};">{row['error_details']}</b>
        </div>
    </div>
    """)