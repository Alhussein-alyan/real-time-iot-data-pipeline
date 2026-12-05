import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import streamlit.components.v1 as st_components
import yaml
from dotenv import load_dotenv

DB_PATH = Path("data/gold/smart_building_dw.db")
CONFIG_PATH = Path("config/building_config.yaml")
BRONZE_DIR = Path("data/bronze")
SILVER_PARQUET = Path("data/silver/iot_readings_clean.parquet")
GOLD_PARQUET = Path("data/gold/zone_hourly_kpis.parquet")


def get_theme(mode: str = "dark") -> dict:
    if mode == "light":
        return {
            "mode": "light",
            "bg": "#F1F5F9",
            "sidebar": "#FFFFFF",
            "card": "#FFFFFF",
            "card_alt": "#F8FAFC",
            "border": "#E2E8F0",
            "text": "#0F172A",
            "muted": "#64748B",
            "accent": "#0284C7",
            "mint": "#0D9488",
            "ok": "#10B981",
            "warn": "#F59E0B",
            "crit": "#EF4444",
            "grid": "rgba(15,23,42,0.06)",
            "plotly_tpl": "plotly_white",
            "ring_track": "#E2E8F0",
        }
    return {
        "mode": "dark",
        "bg": "#0B1220",
        "sidebar": "#0F172A",
        "card": "#131C2E",
        "card_alt": "#0F172A",
        "border": "rgba(148,163,184,0.18)",
        "text": "#F8FAFC",
        "muted": "#94A3B8",
        "accent": "#38BDF8",
        "mint": "#2DD4BF",
        "ok": "#10B981",
        "warn": "#F59E0B",
        "crit": "#F43F5E",
        "grid": "rgba(148,163,184,0.08)",
        "plotly_tpl": "plotly_dark",
        "ring_track": "#1E293B",
    }


def inject_base_styles(theme: dict) -> None:
    st.html(f"""
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@500;700&display=swap');
        html, body, [class*="css"] {{ font-family: 'Inter', sans-serif; }}
        [data-testid="stAppViewContainer"], .stApp {{
            background: {theme['bg']} !important;
            color: {theme['text']} !important;
        }}
        [data-testid="stSidebar"] {{
            background: {theme['sidebar']} !important;
            border-right: 1px solid {theme['border']};
        }}
        [data-testid="stSidebar"] a, [data-testid="stSidebar"] span, [data-testid="stSidebar"] p {{
            color: {theme['text']} !important;
        }}
        [data-testid="stHeader"] {{ background: transparent !important; }}
        .block-container {{ padding-top: 3.4rem !important; padding-bottom: 2.5rem; max-width: 1420px; }}
        footer {{ visibility: hidden; }}
        button[kind="primary"] {{
            background: linear-gradient(135deg, {theme['accent']}, {theme['mint']}) !important;
            border: none !important; color: #0B1220 !important; font-weight: 600 !important;
        }}
        button[kind="secondary"] {{
            background: {theme['card']} !important;
            border: 1px solid {theme['border']} !important;
            color: {theme['text']} !important;
        }}
        .sb-section {{
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.72rem; font-weight: 600; color: {theme['muted']};
            letter-spacing: 0.08em; text-transform: uppercase;
            margin: 1.35rem 0 0.55rem 0;
        }}
        .sb-chart-title {{
            font-size: 0.88rem; font-weight: 600; color: {theme['text']};
            margin-bottom: 0.35rem;
        }}
    </style>
    """)


def load_config() -> dict:
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_all_data() -> dict:
    empty = pd.DataFrame()
    if not DB_PATH.exists():
        return {"zones": empty, "readings": empty, "hourly": empty, "alerts": empty, "metrics": empty}
    conn = sqlite3.connect(DB_PATH)
    try:
        zones = pd.read_sql_query("SELECT * FROM Dim_Zone", conn)
        readings = pd.read_sql_query("""
            SELECT r.*, z.zone_name, z.floor, z.criticality
            FROM Fact_Sensor_Readings r
            LEFT JOIN Dim_Zone z ON r.zone_id = z.zone_id
            ORDER BY r.event_timestamp DESC
        """, conn)
        hourly = pd.read_sql_query("""
            SELECT h.*, z.zone_name
            FROM Fact_Zone_Hourly_Summary h
            LEFT JOIN Dim_Zone z ON h.zone_id = z.zone_id
        """, conn)
        alerts = pd.read_sql_query("""
            SELECT a.*, z.zone_name
            FROM Fact_Alerts a
            LEFT JOIN Dim_Zone z ON a.zone_id = z.zone_id
            ORDER BY a.alert_timestamp DESC
        """, conn)
        try:
            metrics = pd.read_sql_query("SELECT * FROM Fact_Pipeline_Metrics ORDER BY window_ts ASC", conn)
        except Exception:
            metrics = empty
    finally:
        conn.close()
    if not readings.empty:
        readings["event_timestamp"] = pd.to_datetime(readings["event_timestamp"])
    if not metrics.empty:
        metrics["window_ts"] = pd.to_datetime(metrics["window_ts"])
    readings = apply_global_time_filter(readings, "event_timestamp")
    alerts = apply_global_time_filter(alerts, "alert_timestamp")
    return {"zones": zones, "readings": readings, "hourly": hourly, "alerts": alerts, "metrics": metrics}


def load_latest_raw_json(limit: int = 30) -> list[dict]:
    files = sorted(BRONZE_DIR.glob("iot_telemetry_*.jsonl"))
    if not files:
        return []
    lines = files[-1].read_text(encoding="utf-8").strip().splitlines()
    return [json.loads(line) for line in lines[-limit:][::-1]]


def get_pipeline_health() -> dict:
    load_dotenv()
    mode = os.getenv("PIPELINE_MODE", "local").upper()
    eh_ok = bool(os.getenv("AZURE_EVENTHUB_CONNECTION_STR", "").strip())
    bronze_files = sorted(BRONZE_DIR.glob("iot_telemetry_*.jsonl"))
    last_ingest = (
        datetime.fromtimestamp(bronze_files[-1].stat().st_mtime, tz=timezone.utc).strftime("%H:%M:%S UTC")
        if bronze_files else "N/A"
    )
    alert_log = Path("logs/alerts.log")
    return {
        "mode": mode,
        "broker_name": "Azure Event Hubs" if eh_ok else "Local Stream (Event Hubs / Kafka Ready)",
        "broker_status": "CONNECTED" if eh_ok else ("ACTIVE" if bronze_files else "IDLE"),
        "consumer_status": "HEALTHY" if alert_log.exists() and alert_log.stat().st_size > 0 else "IDLE",
        "etl_status": "HEALTHY" if SILVER_PARQUET.exists() and GOLD_PARQUET.exists() else "PENDING",
        "storage_status": "HEALTHY" if DB_PATH.exists() else "OFFLINE",
        "last_ingest": last_ingest,
        "bronze_count": len(bronze_files),
        "dw_size_kb": round(DB_PATH.stat().st_size / 1024, 1) if DB_PATH.exists() else 0.0,
    }


def style_chart(fig: go.Figure, theme: dict, height: int = 290) -> go.Figure:
    fig.update_layout(
        title_text="",
        template=theme["plotly_tpl"],
        paper_bgcolor=theme["card"],
        plot_bgcolor=theme["card"],
        height=height,
        margin=dict(l=16, r=16, t=16, b=50),
        legend=dict(orientation="h", yanchor="top", y=-0.20, xanchor="center", x=0.5, title_text="", font=dict(size=11, color=theme["text"])),
        font=dict(family="Inter, sans-serif", size=12, color=theme["text"]),
    )
    fig.update_xaxes(showgrid=False, linecolor=theme["border"], tickfont=dict(family="JetBrains Mono, monospace", size=10, color=theme["muted"]))
    fig.update_yaxes(gridcolor=theme["grid"], linecolor=theme["border"], tickfont=dict(family="JetBrains Mono, monospace", size=10, color=theme["muted"]))
    return fig


def render_radial_gauges(temp_c: float, hum_pct: float, theme: dict, temp_max: float = 28.0, hum_max: float = 65.0) -> None:
    t_pct = max(0.0, min(1.0, (temp_c - 10.0) / 35.0))
    h_pct = max(0.0, min(1.0, hum_pct / 100.0))
    circ = 2 * 3.14159 * 54
    t_dash = circ * t_pct
    h_dash = circ * h_pct

    doc = f"""<!DOCTYPE html><html><head>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@500;600;700&family=JetBrains+Mono:wght@600;700&display=swap" rel="stylesheet">
    <style>
        html,body{{margin:0;padding:0;background:transparent;font-family:'Inter',sans-serif;overflow:hidden;}}
        .row{{display:grid;grid-template-columns:1fr 1fr;gap:12px;}}
        .gcard{{background:{theme['card']};border:1px solid {theme['border']};border-radius:14px;padding:14px 12px;text-align:center;}}
        .gtitle{{font-size:13px;font-weight:600;color:{theme['muted']};margin-bottom:6px;text-align:left;padding-left:6px;}}
    </style></head><body><div class="row">
        <div class="gcard">
            <div class="gtitle">Temperature</div>
            <svg viewBox="0 0 140 140" width="132" height="132">
                <circle cx="70" cy="70" r="54" fill="none" stroke="{theme['ring_track']}" stroke-width="11"/>
                <circle cx="70" cy="70" r="54" fill="none" stroke="{theme['mint']}" stroke-width="11" stroke-linecap="round"
                        stroke-dasharray="{t_dash:.1f} {circ:.1f}" transform="rotate(-90 70 70)"/>
                <text x="70" y="62" text-anchor="middle" fill="{theme['muted']}" font-size="10">SLA ≤ {temp_max:.0f}°C</text>
                <text x="70" y="83" text-anchor="middle" fill="{theme['text']}" font-family="JetBrains Mono,monospace" font-size="20" font-weight="700">{temp_c:.1f}°C</text>
            </svg>
        </div>
        <div class="gcard">
            <div class="gtitle">Humidity</div>
            <svg viewBox="0 0 140 140" width="132" height="132">
                <circle cx="70" cy="70" r="54" fill="none" stroke="{theme['ring_track']}" stroke-width="11"/>
                <circle cx="70" cy="70" r="54" fill="none" stroke="{theme['accent']}" stroke-width="11" stroke-linecap="round"
                        stroke-dasharray="{h_dash:.1f} {circ:.1f}" transform="rotate(-90 70 70)"/>
                <text x="70" y="62" text-anchor="middle" fill="{theme['muted']}" font-size="10">SLA ≤ {hum_max:.0f}%</text>
                <text x="70" y="83" text-anchor="middle" fill="{theme['text']}" font-family="JetBrains Mono,monospace" font-size="20" font-weight="700">{hum_pct:.0f}%</text>
            </svg>
        </div>
    </div></body></html>"""
    st_components.html(doc, height=192)


def render_floor_plan(zone_metrics: dict, selected_zone: str, theme: dict) -> None:
    rooms = [
        ("Open Workspace", "FLOOR 2 · COMFORT ZONE", 28, 28, "SNS-WRK-01", "SNS-WRK-02"),
        ("Conference Hall", "FLOOR 4 · DYNAMIC OCCUPANCY", 412, 28, "SNS-CNF-01", "SNS-CNF-02"),
        ("Server Room", "FLOOR 1 · CRITICAL SLA (<27°C)", 28, 202, "SNS-SRV-01", "SNS-SRV-02"),
        ("HVAC Mechanical Room", "BASEMENT · HIGH POWER LOAD", 412, 202, "SNS-HVC-01", "SNS-HVC-02"),
    ]
    blocks = []
    for name, sub, x, y, s1, s2 in rooms:
        m = zone_metrics.get(name, {"temp": 0.0, "hum": 0.0, "co2": 0, "power": 0.0, "status": "NORMAL"})
        st_name = m["status"]
        col, bg = (
            (theme["crit"], "rgba(244,63,94,0.18)") if st_name == "CRITICAL"
            else (theme["warn"], "rgba(245,158,11,0.18)") if st_name == "WARNING"
            else (theme["ok"], "rgba(16,185,129,0.16)")
        )
        sel = name == selected_zone
        b_col = theme["accent"] if sel else theme["border"]
        b_w = "2.2" if sel else "1.1"
        r_fill = ("rgba(56,189,248,0.10)" if theme["mode"] == "dark" else "#EFF6FF") if sel else theme["card_alt"]
        title = "HVAC MECHANICAL" if "HVAC" in name else name.upper()
        blocks.append(f"""
        <g>
            <rect x="{x}" y="{y}" width="320" height="160" rx="10" fill="{r_fill}" stroke="{b_col}" stroke-width="{b_w}"/>
            <text x="{x+16}" y="{y+28}" fill="{theme['text']}" font-family="Inter, sans-serif" font-size="13" font-weight="700">{title}</text>
            <text x="{x+16}" y="{y+46}" fill="{theme['muted']}" font-family="JetBrains Mono, monospace" font-size="9.5">{sub}</text>
            <rect x="{x+216}" y="{y+13}" width="88" height="22" rx="11" fill="{bg}" stroke="{col}" stroke-width="0.9"/>
            <text x="{x+260}" y="{y+27.5}" text-anchor="middle" fill="{col}" font-family="JetBrains Mono, monospace" font-size="9.5" font-weight="600">{st_name}</text>
            <text x="{x+16}" y="{y+90}" fill="{theme['mint']}" font-family="JetBrains Mono, monospace" font-size="20" font-weight="700">{m['temp']:.1f}°C</text>
            <text x="{x+110}" y="{y+90}" fill="{theme['muted']}" font-family="JetBrains Mono, monospace" font-size="12">{m['hum']:.0f}% RH</text>
            <text x="{x+16}" y="{y+116}" fill="{theme['text']}" font-family="JetBrains Mono, monospace" font-size="11">CO2: {m['co2']:.0f} ppm · {m['power']:.1f} kW</text>
            <text x="{x+16}" y="{y+140}" fill="{theme['muted']}" font-family="JetBrains Mono, monospace" font-size="10">{s1} · {s2}</text>
            <circle cx="{x+258}" cy="{y+100}" r="14" fill="{bg}"/><circle cx="{x+258}" cy="{y+100}" r="5.5" fill="{col}"/>
            <circle cx="{x+292}" cy="{y+128}" r="11" fill="{bg}"/><circle cx="{x+292}" cy="{y+128}" r="4.5" fill="{col}"/>
        </g>
        """)

    doc = f"""<!DOCTYPE html><html><head>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@600;700&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
    <style>html,body{{margin:0;padding:0;background:transparent;overflow:hidden;}}
    .wrap{{background:{theme['card']};border:1px solid {theme['border']};border-radius:14px;padding:10px;}}</style>
    </head><body><div class="wrap">
    <svg viewBox="0 0 760 390" width="100%" height="385" xmlns="http://www.w3.org/2000/svg">
        <defs><pattern id="g" width="24" height="24" patternUnits="userSpaceOnUse">
            <path d="M 24 0 L 0 0 0 24" fill="none" stroke="{theme['grid']}" stroke-width="1"/>
        </pattern></defs>
        <rect x="0" y="0" width="760" height="390" rx="10" fill="url(#g)"/>
        <rect x="16" y="16" width="728" height="358" rx="12" fill="none" stroke="{theme['border']}" stroke-width="1.4" stroke-dasharray="6 4"/>
        <rect x="358" y="28" width="44" height="334" rx="6" fill="{theme['card_alt']}" stroke="{theme['border']}" stroke-width="1"/>
        <text x="380" y="195" text-anchor="middle" fill="{theme['muted']}" font-family="JetBrains Mono, monospace" font-size="9.5" transform="rotate(-90 380 195)">SMARTBUILD HQ · CENTRAL CORRIDOR</text>
        {''.join(blocks)}
    </svg></div></body></html>"""
    st_components.html(doc, height=412)


def render_live_feed(raw_messages: list[dict], theme: dict) -> None:
    if not raw_messages:
        st.info("No live events yet.")
        return
    rows = []
    for msg in raw_messages[:8]:
        ts = str(msg.get("event_timestamp", ""))[11:19]
        sensor = msg.get("sensor_id", "UNKNOWN")
        zone = msg.get("zone_name", "")
        anom = msg.get("injected_anomaly", "NONE")
        temp, hum, pwr = msg.get("temperature_c"), msg.get("humidity_pct"), msg.get("power_kw")
        if anom != "NONE":
            badge = f'<span style="background:rgba(244,63,94,0.16);color:{theme["crit"]};border:1px solid {theme["crit"]}55;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">ALERT</span>'
            txt = f"{anom.replace('_', ' ').title()} in {zone} ({temp}°C · {pwr} kW)"
        else:
            badge = f'<span style="background:rgba(16,185,129,0.14);color:{theme["ok"]};border:1px solid {theme["ok"]}55;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">NORMAL</span>'
            txt = f"Telemetry received · {zone} · {temp}°C · {hum}% RH · {pwr} kW"
        rows.append(
            f'<div style="display:flex;justify-content:space-between;align-items:center;padding:0.55rem 0.9rem;border-bottom:1px solid {theme["border"]};font-size:0.82rem;">'
            f'<div style="display:flex;align-items:center;gap:12px;">'
            f'<span style="font-family:JetBrains Mono,monospace;color:{theme["accent"]};font-weight:600;">{sensor}</span>'
            f'<span style="font-family:JetBrains Mono,monospace;color:{theme["muted"]};font-size:0.75rem;">{ts} UTC</span>'
            f'<span style="color:{theme["text"]};">{txt}</span></div><div>{badge}</div></div>'
        )
    st.html(
        f'<div style="background:{theme["card"]};border:1px solid {theme["border"]};border-radius:12px;overflow:hidden;">'
        f'<div style="display:flex;justify-content:space-between;align-items:center;padding:0.65rem 0.95rem;background:{theme["card_alt"]};border-bottom:1px solid {theme["border"]};">'
        f'<span style="font-size:0.84rem;font-weight:600;color:{theme["text"]};">Live Event Stream</span>'
        f'<span style="color:{theme["ok"]};font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">● STREAMING</span></div>'
        + "".join(rows) + '</div>'
    )


ZONE_COLORS = {
    "HVAC Mechanical Room": "#38BDF8",
    "Server Room": "#818CF8",
    "Open Workspace": "#2DD4BF",
    "Conference Hall": "#F59E0B",
}


def apply_global_time_filter(df: pd.DataFrame, ts_col: str = "event_timestamp") -> pd.DataFrame:
    if df.empty or ts_col not in df.columns:
        return df
    scope = st.session_state.get("global_time_scope", "All Data")
    if scope == "All Data":
        return df
    from datetime import timedelta
    ts_series = pd.to_datetime(df[ts_col], utc=True, errors="coerce")
    max_ts = ts_series.max()
    if pd.isna(max_ts):
        return df
    mins = {"Last 15 Minutes": 15, "Last 1 Hour": 60, "Last 24 Hours": 1440}.get(scope)
    if not mins:
        return df
    return df[ts_series >= max_ts - timedelta(minutes=mins)].copy()


def evaluate_reading_sla(row: dict, thresholds_map: dict) -> tuple[str, list[str]]:
    th = thresholds_map.get(row.get("zone_id"))
    if not th:
        return "NORMAL", []
    reasons = []
    is_crit = False
    crit_zone = row.get("criticality") == "HIGH"
    temp, hum, co2, pwr, occ = (
        row.get("temperature_c"), row.get("humidity_pct"),
        row.get("co2_ppm"), row.get("power_kw"), row.get("occupancy_count"),
    )
    if temp is None:
        reasons.append("SENSOR_NULL_GLITCH")
    elif temp > th["temp_max"]:
        reasons.append(f"OVERHEAT_BREACH ({temp:.1f}°C > {th['temp_max']}°C)")
        if crit_zone:
            is_crit = True
    elif temp < th["temp_min"]:
        reasons.append(f"UNDERCOOL_BREACH ({temp:.1f}°C < {th['temp_min']}°C)")
    if hum is not None and (hum > th["humidity_max"] or hum < th["humidity_min"]):
        reasons.append(f"HUMIDITY_BREACH ({hum:.1f}%)")
    if co2 is not None and co2 > th["co2_max"]:
        reasons.append(f"CO2_VENTILATION_FAULT ({int(co2)} ppm)")
        if co2 > th["co2_max"] + 400:
            is_crit = True
    if pwr is not None and pwr > th["power_max"]:
        reasons.append(f"POWER_OVERLOAD ({pwr:.1f} kW)")
        is_crit = True
    elif pwr is not None and occ == 0 and pwr > th["idle_power_waste_kw"]:
        reasons.append(f"ENERGY_WASTE_IDLE ({pwr:.1f} kW @ 0 occ)")

    if not reasons:
        return "NORMAL", []
    return ("CRITICAL" if is_crit else "WARNING"), reasons


