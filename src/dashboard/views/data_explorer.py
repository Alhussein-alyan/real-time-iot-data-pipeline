import json
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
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
    load_config,
)

REQUIRED_FIELDS = [
    "event_id", "event_timestamp", "building_id", "zone_id", "zone_name",
    "sensor_id", "temperature_c", "humidity_pct", "co2_ppm", "power_kw", "occupancy_count",
]

theme = get_theme(st.session_state.get("theme_mode", "dark"))
inject_base_styles(theme)

st.html(f"""
<div style="font-size:1.5rem;font-weight:700;color:{theme['text']};letter-spacing:-0.02em;">Data Inspection & Quality Workbench</div>
<div style="font-size:0.86rem;color:{theme['muted']};margin-bottom:0.8rem;">Explore raw Bronze payloads, audit data quality & schema compliance, and trace Bronze → Silver → Gold lineage</div>
""")


def load_all_bronze_events(limit: int = 2000) -> tuple[list[dict], int]:
    files = sorted(BRONZE_DIR.glob("iot_telemetry_*.jsonl"))
    events = []
    for fp in files:
        for line in fp.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    events = events[::-1]
    return events[:limit], len(files)


def file_mtime(p: Path) -> str:
    if not p.exists():
        return "N/A"
    return datetime.fromtimestamp(p.stat().st_mtime, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


config = load_config()
health = get_pipeline_health()
data = load_all_data()
readings_df = data["readings"]
hourly_df = data["hourly"]
alerts_df = data["alerts"]
raw_msgs, bronze_file_cnt = load_all_bronze_events()

interval_s = config.get("simulation", {}).get("interval_seconds", 5)
thresholds_map = {z["zone_id"]: z["thresholds"] for z in config.get("zones", [])}


def evaluate_sla(msg: dict) -> list[tuple[str, str]]:
    th = thresholds_map.get(msg.get("zone_id"))
    if not th:
        return []
    viols = []
    temp, hum, co2, pwr, occ = (
        msg.get("temperature_c"), msg.get("humidity_pct"),
        msg.get("co2_ppm"), msg.get("power_kw"), msg.get("occupancy_count"),
    )
    if temp is None:
        viols.append(("SENSOR_NULL", "Temperature is NULL (sensor glitch)"))
    elif temp > th["temp_max"]:
        viols.append(("OVERHEAT", f"Temp {temp}°C > {th['temp_max']}°C (+{temp - th['temp_max']:.2f}°C)"))
    elif temp < th["temp_min"]:
        viols.append(("UNDERCOOL", f"Temp {temp}°C < {th['temp_min']}°C ({temp - th['temp_min']:.2f}°C)"))

    if hum is not None and hum > th["humidity_max"]:
        viols.append(("HUMIDITY_HIGH", f"Humidity {hum}% > {th['humidity_max']}% (+{hum - th['humidity_max']:.1f}%)"))
    elif hum is not None and hum < th["humidity_min"]:
        viols.append(("HUMIDITY_LOW", f"Humidity {hum}% < {th['humidity_min']}% ({hum - th['humidity_min']:.1f}%)"))

    if co2 is not None and co2 > th["co2_max"]:
        viols.append(("CO2_HIGH", f"CO2 {co2} ppm > {th['co2_max']} ppm (+{co2 - th['co2_max']} ppm)"))

    if pwr is not None and pwr > th["power_max"]:
        viols.append(("POWER_OVERLOAD", f"Power {pwr} kW > {th['power_max']} kW (+{pwr - th['power_max']:.2f} kW)"))
    elif pwr is not None and occ == 0 and pwr > th["idle_power_waste_kw"]:
        viols.append(("ENERGY_WASTE", f"Idle power {pwr} kW > {th['idle_power_waste_kw']} kW at 0 occupancy"))
    return viols


# Real Data Quality & Freshness Computation
seen_ids = set()
dup_ids = set()
null_cnt = 0
invalid_ts_cnt = 0
schema_fail_cnt = 0
sla_viol_cnt = 0
injected_cnt = 0
latest_dt = None

for m in raw_msgs:
    eid = m.get("event_id")
    if eid in seen_ids:
        dup_ids.add(eid)
    seen_ids.add(eid)

    if any(m.get(f) is None for f in ("temperature_c", "humidity_pct", "co2_ppm", "power_kw")):
        null_cnt += 1
    if any(f not in m for f in REQUIRED_FIELDS):
        schema_fail_cnt += 1
    if m.get("injected_anomaly", "NONE") != "NONE":
        injected_cnt += 1
    if evaluate_sla(m):
        sla_viol_cnt += 1
    try:
        dt = datetime.fromisoformat(str(m.get("event_timestamp")))
        if latest_dt is None or dt > latest_dt:
            latest_dt = dt
    except Exception:
        invalid_ts_cnt += 1

freshness_lbl = "NO DATA"
fresh_col = theme["muted"]
latest_ts_str = "N/A"
if latest_dt is not None:
    latest_ts_str = latest_dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    age_s = max(0, int((datetime.now(timezone.utc) - latest_dt).total_seconds()))
    if age_s < 120:
        freshness_lbl, fresh_col = f"FRESH ({age_s}s ago)", theme["ok"]
    elif age_s < 3600:
        freshness_lbl, fresh_col = f"DELAYED ({age_s // 60}m ago)", theme["warn"]
    else:
        freshness_lbl, fresh_col = f"STALE ({age_s // 3600}h ago)", theme["muted"]

# Compact Data Quality & Freshness Summary Strip
st.html(f"""
<div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.9rem 1.3rem;margin-bottom:0.9rem;">
    <div style="display:flex;justify-content:space-between;align-items:center;padding-bottom:0.6rem;margin-bottom:0.65rem;border-bottom:1px solid {theme['border']};font-size:0.76rem;">
        <span style="font-family:JetBrains Mono,monospace;color:{theme['muted']};">Latest Event: <b style="color:{theme['text']};">{latest_ts_str}</b> · Interval: {interval_s}s · Files: {bronze_file_cnt}</span>
        <span style="color:{fresh_col};border:1px solid {fresh_col}55;background:{fresh_col}1A;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.68rem;font-weight:600;">{freshness_lbl}</span>
    </div>
    <div style="display:grid;grid-template-columns:repeat(6,1fr);gap:0.75rem;text-align:center;">
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:{theme['accent']};">{len(raw_msgs):,}</div><div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Bronze Events</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:{theme['warn'] if null_cnt else theme['ok']};">{null_cnt}</div><div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Null Values</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:{theme['crit'] if dup_ids else theme['ok']};">{len(dup_ids)}</div><div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Duplicates</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:{theme['crit'] if (invalid_ts_cnt + schema_fail_cnt) else theme['ok']};">{invalid_ts_cnt + schema_fail_cnt}</div><div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Schema/TS Errors</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:{theme['crit']};">{sla_viol_cnt}</div><div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">SLA Violations</div></div>
        <div><div style="font-family:JetBrains Mono,monospace;font-size:1.3rem;font-weight:700;color:#818CF8;">{injected_cnt}</div><div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Injected Faults</div></div>
    </div>
</div>
""")

t1, t2, t3, t4 = st.tabs([
    f"Bronze Stream ({len(raw_msgs):,})",
    f"Silver Cleaned ({len(readings_df):,})",
    f"Gold Hourly KPIs ({len(hourly_df):,})",
    "Storage & Metadata",
])

with t1:
    if not raw_msgs:
        st.info("No Bronze JSONL events found in data/bronze/. Run the simulator first.")
    else:
        f1, f2, f3, f4 = st.columns([1.8, 1.1, 1.1, 1.1])
        with f1:
            search_q = st.text_input("Search", placeholder="Search Event ID, Device, Zone, or field...")
        with f2:
            sel_zone = st.selectbox("Zone", ["All Zones"] + sorted({m.get("zone_name", "") for m in raw_msgs}))
        with f3:
            sel_dev = st.selectbox("Device ID", ["All Devices"] + sorted({m.get("sensor_id", "") for m in raw_msgs}))
        with f4:
            sel_evt_type = st.selectbox("Event Type", ["All Types"] + sorted({m.get("injected_anomaly", "NONE") for m in raw_msgs}))

        g1, g2, g3, g4 = st.columns([1.3, 1.1, 1.1, 0.9])
        with g1:
            dq_filter = st.selectbox("Quality / Anomaly Filter", ["All Events", "SLA Violations Only", "Null Values Only", "Injected Faults Only", "Normal Only"])
        with g2:
            time_win = st.selectbox("Time Range", ["All Data", "Last 15 Minutes", "Last 1 Hour", "Last 24 Hours"])
        with g3:
            sort_by = st.selectbox("Sort By", ["Newest First", "Oldest First", "SLA Violations First", "Event Type"])
        with g4:
            page_size = st.selectbox("Page Size", [10, 20, 50], index=0)

        filtered = []
        for m in raw_msgs:
            if sel_zone != "All Zones" and m.get("zone_name") != sel_zone:
                continue
            if sel_dev != "All Devices" and m.get("sensor_id") != sel_dev:
                continue
            if sel_evt_type != "All Types" and m.get("injected_anomaly", "NONE") != sel_evt_type:
                continue
            viols = evaluate_sla(m)
            has_null = any(m.get(f) is None for f in ("temperature_c", "humidity_pct", "co2_ppm", "power_kw"))
            if dq_filter == "SLA Violations Only" and not viols:
                continue
            if dq_filter == "Null Values Only" and not has_null:
                continue
            if dq_filter == "Injected Faults Only" and m.get("injected_anomaly", "NONE") == "NONE":
                continue
            if dq_filter == "Normal Only" and (viols or m.get("injected_anomaly", "NONE") != "NONE"):
                continue
            if time_win != "All Data" and latest_dt is not None:
                try:
                    mdt = datetime.fromisoformat(str(m.get("event_timestamp")))
                    delta_map = {"Last 15 Minutes": 15, "Last 1 Hour": 60, "Last 24 Hours": 1440}
                    if mdt < latest_dt - timedelta(minutes=delta_map[time_win]):
                        continue
                except Exception:
                    pass
            if search_q.strip() and search_q.lower() not in json.dumps(m).lower():
                continue
            filtered.append((m, viols))

        if sort_by == "Oldest First":
            filtered = list(reversed(filtered))
        elif sort_by == "SLA Violations First":
            filtered = sorted(filtered, key=lambda x: (0 if x[1] else 1))
        elif sort_by == "Event Type":
            filtered = sorted(filtered, key=lambda x: x[0].get("injected_anomaly", "NONE"))

        if not filtered:
            st.warning("No Bronze events match your active filters.")
        else:
            total_pages = max(1, math.ceil(len(filtered) / page_size))
            master_col, detail_col = st.columns([1.15, 1.85], gap="medium")

            with master_col:
                p1, p2 = st.columns([1.5, 1])
                with p1:
                    st.caption(f"{len(filtered):,} events · Page 1–{total_pages} (select row(s) to inspect/export)")
                with p2:
                    page_num = st.number_input("Page", min_value=1, max_value=total_pages, value=1, label_visibility="collapsed")

                start = (page_num - 1) * page_size
                page_slice = filtered[start:start + page_size]

                master_df = pd.DataFrame([
                    {
                        "Event ID": str(m.get("event_id", ""))[:8],
                        "Device": m.get("sensor_id"),
                        "Time (UTC)": str(m.get("event_timestamp", ""))[11:19],
                        "Zone": m.get("zone_name"),
                        "Type": m.get("injected_anomaly", "NONE"),
                        "Status": "ANOMALY" if v else "NORMAL",
                    }
                    for m, v in page_slice
                ])

                sel_evt = st.dataframe(
                    master_df, width="stretch", hide_index=True, height=430,
                    on_select="rerun", selection_mode="multi-row",
                )
                sel_rows = sel_evt.selection.rows if sel_evt and sel_evt.selection else []
                sel_msgs = [page_slice[i][0] for i in sel_rows if i < len(page_slice)] if sel_rows else [page_slice[0][0]]
                sel_msg, sel_viols = page_slice[sel_rows[0]] if sel_rows else page_slice[0]

                ex1, ex2 = st.columns(2)
                with ex1:
                    st.download_button(
                        f"Export Selected CSV ({len(sel_msgs)})",
                        pd.DataFrame(sel_msgs).to_csv(index=False).encode("utf-8"),
                        "selected_bronze_events.csv", "text/csv", width="stretch",
                    )
                with ex2:
                    st.download_button(
                        f"Export Selected JSON ({len(sel_msgs)})",
                        json.dumps(sel_msgs, indent=2).encode("utf-8"),
                        "selected_bronze_events.json", "application/json", width="stretch",
                    )

            with detail_col:
                ev_id = sel_msg.get("event_id", "")
                anom = sel_msg.get("injected_anomaly", "NONE")
                sc = theme["crit"] if sel_viols else theme["ok"]
                status_badge = f"SLA BREACH ({len(sel_viols)})" if sel_viols else "WITHIN SLA"

                st.html(f"""
                <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:12px;padding:0.9rem 1.15rem;margin-bottom:0.7rem;">
                    <div style="display:flex;justify-content:space-between;align-items:center;">
                        <div>
                            <span style="font-family:JetBrains Mono,monospace;color:{theme['accent']};font-weight:700;font-size:1rem;">{sel_msg.get('sensor_id')}</span>
                            <span style="color:{theme['text']};font-weight:600;margin-left:8px;">{sel_msg.get('zone_name')} · Floor {sel_msg.get('floor')}</span>
                        </div>
                        <span style="color:{sc};border:1px solid {sc}55;background:{sc}1A;padding:2px 10px;border-radius:999px;font-family:JetBrains Mono,monospace;font-size:0.7rem;font-weight:600;">{status_badge}</span>
                    </div>
                    <div style="font-family:JetBrains Mono,monospace;color:{theme['muted']};font-size:0.74rem;margin-top:5px;">
                        event_id: {ev_id} · timestamp: {sel_msg.get('event_timestamp')} · injected_flag: {anom}
                    </div>
                </div>
                """)

                d_ov, d_json, d_lin = st.tabs(["Overview & SLA Check", "Raw JSON & Schema", "Lineage & Metadata"])

                with d_ov:
                    th = thresholds_map.get(sel_msg.get("zone_id"), {})
                    temp_disp = f"{sel_msg.get('temperature_c')} °C" if sel_msg.get("temperature_c") is not None else "NULL"
                    st.html(f"""
                    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:0.8rem;">
                        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.85rem;">
                            <div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Temperature (SLA ≤ {th.get('temp_max','-')}°C)</div>
                            <div style="font-family:JetBrains Mono,monospace;font-size:1.1rem;font-weight:700;color:{theme['mint']};">{temp_disp}</div>
                        </div>
                        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.85rem;">
                            <div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Humidity (SLA ≤ {th.get('humidity_max','-')}%)</div>
                            <div style="font-family:JetBrains Mono,monospace;font-size:1.1rem;font-weight:700;color:{theme['text']};">{sel_msg.get('humidity_pct')} %</div>
                        </div>
                        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.85rem;">
                            <div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">CO2 (SLA ≤ {th.get('co2_max','-')} ppm)</div>
                            <div style="font-family:JetBrains Mono,monospace;font-size:1.1rem;font-weight:700;color:{theme['text']};">{sel_msg.get('co2_ppm')} ppm</div>
                        </div>
                        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.85rem;">
                            <div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Power (Max {th.get('power_max','-')} kW)</div>
                            <div style="font-family:JetBrains Mono,monospace;font-size:1.1rem;font-weight:700;color:{theme['warn']};">{sel_msg.get('power_kw')} kW</div>
                        </div>
                        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.85rem;">
                            <div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">Occupancy</div>
                            <div style="font-family:JetBrains Mono,monospace;font-size:1.1rem;font-weight:700;color:{theme['text']};">{sel_msg.get('occupancy_count')} people</div>
                        </div>
                        <div style="background:{theme['card']};border:1px solid {theme['border']};border-radius:10px;padding:0.65rem 0.85rem;">
                            <div style="font-size:0.68rem;color:{theme['muted']};text-transform:uppercase;">HVAC · Criticality</div>
                            <div style="font-family:JetBrains Mono,monospace;font-size:1.0rem;font-weight:700;color:{theme['accent']};">{sel_msg.get('hvac_status')} · {sel_msg.get('criticality')}</div>
                        </div>
                    </div>
                    """)

                    if sel_viols:
                        items = "".join(f"<li style='margin:3px 0;color:{theme['text']};'><b>{code}:</b> {desc}</li>" for code, desc in sel_viols)
                        st.html(f"""
                        <div style="background:rgba(244,63,94,0.08);border:1px solid {theme['crit']}55;border-left:4px solid {theme['crit']};border-radius:10px;padding:0.75rem 1rem;">
                            <div style="font-family:JetBrains Mono,monospace;font-size:0.72rem;font-weight:700;color:{theme['crit']};margin-bottom:4px;">DETECTED SLA VIOLATIONS ({len(sel_viols)})</div>
                            <ul style="margin:0;padding-left:1.2rem;font-size:0.82rem;">{items}</ul>
                        </div>
                        """)
                    else:
                        st.html(f"""
                        <div style="background:rgba(16,185,129,0.08);border:1px solid {theme['ok']}44;border-left:4px solid {theme['ok']};border-radius:10px;padding:0.7rem 1rem;font-size:0.83rem;color:{theme['text']};">
                            All sensor readings comply with configured zone SLA thresholds.
                        </div>
                        """)

                with d_json:
                    key_q = st.text_input("Search JSON fields", placeholder="Filter keys/values...", key="wb_json_q")
                    shown_json = (
                        {k: v for k, v in sel_msg.items() if key_q.lower() in f"{k}:{v}".lower()}
                        if key_q.strip() else sel_msg
                    )
                    st.code(json.dumps(shown_json, indent=2), language="json")
                    with st.expander("Schema & Data Type Validation", expanded=False):
                        schema_rows = []
                        for f in REQUIRED_FIELDS:
                            present = f in sel_msg
                            val = sel_msg.get(f)
                            st_val = "MISSING" if not present else ("NULL" if val is None else "VALID")
                            schema_rows.append({"Field": f, "Type": type(val).__name__, "Required": "Yes", "Validation": st_val})
                        st.dataframe(pd.DataFrame(schema_rows), width="stretch", hide_index=True)

                with d_lin:
                    silver_match = readings_df[readings_df["event_id"] == ev_id] if not readings_df.empty else pd.DataFrame()
                    alert_match = alerts_df[alerts_df["event_id"] == ev_id] if not alerts_df.empty else pd.DataFrame()
                    in_silver = not silver_match.empty
                    in_gold = False
                    s_detail = "Not yet processed into Silver layer"
                    g_detail = "Not yet aggregated in Gold KPIs"

                    if in_silver:
                        sr = silver_match.iloc[0]
                        imputed_note = " (Imputed from NULL)" if sel_msg.get("temperature_c") is None else ""
                        s_detail = f"Temp: {sr['temperature_c']}°C{imputed_note} · Z-Score: {sr['temp_zscore']} · Flag: {sr['anomaly_reason']}"
                        if not hourly_df.empty:
                            gm = hourly_df[
                                (hourly_df["zone_id"] == sr["zone_id"])
                                & (hourly_df["reading_date"] == sr["reading_date"])
                                & (hourly_df["reading_hour"] == sr["reading_hour"])
                            ]
                            if not gm.empty:
                                in_gold = True
                                gr = gm.iloc[0]
                                g_detail = f"Aggregated in {gr['reading_date']} H{int(gr['reading_hour']):02d} ({int(gr['reading_count'])} readings · {int(gr['anomaly_count'])} anomalies)"

                    a_ok = not alert_match.empty
                    a_detail = f"{len(alert_match)} alert(s) logged in Fact_Alerts ({', '.join(alert_match['alert_type'].tolist())})" if a_ok else "No alert raised (within SLA or pending replay)"

                    def lcard(title: str, ok: bool, status_txt: str, desc: str) -> str:
                        col = theme["ok"] if ok else theme["muted"]
                        return (
                            f'<div style="background:{theme["card"]};border:1px solid {theme["border"]};border-left:3px solid {col};border-radius:10px;padding:0.7rem 0.95rem;margin-bottom:0.5rem;">'
                            f'<div style="display:flex;justify-content:space-between;align-items:center;">'
                            f'<span style="font-weight:700;color:{theme["text"]};font-size:0.85rem;">{title}</span>'
                            f'<span style="color:{col};font-family:JetBrains Mono,monospace;font-size:0.68rem;font-weight:700;">{status_txt}</span></div>'
                            f'<div style="font-family:JetBrains Mono,monospace;font-size:0.75rem;color:{theme["muted"]};margin-top:4px;">{desc}</div></div>'
                        )

                    st.html(
                        lcard("1. Bronze Layer (Raw JSONL)", True, "VERIFIED", f"Ingested at {sel_msg.get('event_timestamp')} · Building {sel_msg.get('building_id')}")
                        + lcard("2. Silver Layer (Fact_Sensor_Readings)", in_silver, "VERIFIED" if in_silver else "PENDING", s_detail)
                        + lcard("3. Gold Layer (Fact_Zone_Hourly_Summary)", in_gold, "VERIFIED" if in_gold else "PENDING", g_detail)
                        + lcard("4. Stream Alert Engine (Fact_Alerts)", a_ok, "ALERT LOGGED" if a_ok else "NO ALERT", a_detail)
                    )

with t2:
    st.caption(f"Silver Parquet updated: {file_mtime(SILVER_PARQUET)} · Total cleaned records: {len(readings_df):,}")
    st.dataframe(readings_df.head(200), width="stretch", hide_index=True)
    if not readings_df.empty:
        st.download_button("Download Silver CSV", readings_df.to_csv(index=False).encode("utf-8"), "smartbuild_silver.csv", "text/csv")

with t3:
    st.caption(f"Gold Parquet updated: {file_mtime(GOLD_PARQUET)} · Total hourly zone aggregations: {len(hourly_df):,}")
    st.dataframe(hourly_df, width="stretch", hide_index=True)
    if not hourly_df.empty:
        st.download_button("Download Gold KPIs CSV", hourly_df.to_csv(index=False).encode("utf-8"), "smartbuild_gold_kpis.csv", "text/csv")

with t4:
    bronze_files = sorted(BRONZE_DIR.glob("iot_telemetry_*.jsonl"))
    b_kb = round(sum(f.stat().st_size for f in bronze_files) / 1024, 1) if bronze_files else 0.0
    s_kb = round(SILVER_PARQUET.stat().st_size / 1024, 1) if SILVER_PARQUET.exists() else 0.0
    g_kb = round(GOLD_PARQUET.stat().st_size / 1024, 1) if GOLD_PARQUET.exists() else 0.0
    st.html(f"""
    <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-top:0.5rem;">
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-top:3px solid #D97706;border-radius:12px;padding:1rem;">
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">Bronze (Raw JSONL)</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['text']};margin-top:4px;">{b_kb} KB</div>
            <div style="font-size:0.76rem;color:{theme['muted']};">{len(bronze_files)} file(s) · {len(raw_msgs):,} events</div>
        </div>
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-top:3px solid #94A3B8;border-radius:12px;padding:1rem;">
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">Silver (Parquet)</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['text']};margin-top:4px;">{s_kb} KB</div>
            <div style="font-size:0.76rem;color:{theme['muted']};">{len(readings_df):,} rows · {file_mtime(SILVER_PARQUET)[11:19]}</div>
        </div>
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-top:3px solid #F59E0B;border-radius:12px;padding:1rem;">
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">Gold KPIs (Parquet)</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['text']};margin-top:4px;">{g_kb} KB</div>
            <div style="font-size:0.76rem;color:{theme['muted']};">{len(hourly_df):,} summaries · {file_mtime(GOLD_PARQUET)[11:19]}</div>
        </div>
        <div style="background:{theme['card']};border:1px solid {theme['border']};border-top:3px solid {theme['accent']};border-radius:12px;padding:1rem;">
            <div style="font-size:0.72rem;color:{theme['muted']};text-transform:uppercase;font-weight:600;">SQL Data Warehouse</div>
            <div style="font-family:JetBrains Mono,monospace;font-size:1.45rem;font-weight:700;color:{theme['accent']};margin-top:4px;">{health['dw_size_kb']} KB</div>
            <div style="font-size:0.76rem;color:{theme['muted']};">{len(readings_df) + len(alerts_df):,} fact rows · {file_mtime(DB_PATH)[11:19]}</div>
        </div>
    </div>
    """)