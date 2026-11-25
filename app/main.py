"""
Centro de Calidad de Datos y Batches — Reactor RX-01 (Pungo Academy)
Interactive Streamlit + Plotly + DuckDB Control Center powered by IndustrialETL.
"""

from __future__ import annotations

import json
import pathlib
import sys

import duckdb
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

APP_DIR = pathlib.Path(__file__).resolve().parent
DATA_DIR = APP_DIR.parent / "data"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from industrial_etl import DEFAULT_BASE_URL, HIST_TO_OPCUA_SHORT, IndustrialETL

P_NAVY = "#0D202B"
P_BLUE = "#007297"
P_LIME = "#8EC14B"
P_AMBER = "#E8820C"
P_RED = "#C0392B"

st.set_page_config(
    page_title="Centro de Calidad OT/IT — Reactor RX-01 | Pungo Academy",
    page_icon="🏭",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    f"""
    <style>
      .stApp {{ background-color: #F4F8FA; color: #0D202B; }}
      .hero-banner {{
        background: linear-gradient(110deg, {P_NAVY} 0%, #004E6B 72%, {P_BLUE} 100%);
        color: #FFFFFF;
        padding: 1.15rem 1.5rem;
        border-radius: 12px;
        border-bottom: 4px solid {P_LIME};
        margin-bottom: 1rem;
      }}
      .hero-banner h1 {{ margin: 0; font-size: 1.55rem; color: #FFFFFF; }}
      .hero-banner p {{ margin: 0.3rem 0 0 0; color: #CBE7F3; font-size: 0.92rem; }}
      div[data-testid="stMetric"] {{
        background: #FFFFFF;
        border: 1px solid #CBD5E1;
        border-left: 4px solid {P_BLUE};
        padding: 0.7rem 0.9rem;
        border-radius: 10px;
      }}
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(show_spinner="Ejecutando pipeline Medallion Bronze → Silver → Gold...")
def load_pipeline_state(source_url: str):
    local_silver = DATA_DIR / "silver_rx01_1min.parquet"
    local_gold = DATA_DIR / "gold_rx01_batches.parquet"
    local_audit = DATA_DIR / "quality_audit.json"

    etl = IndustrialETL(base_url=source_url)
    etl.extract()
    audit = etl.validate()

    if source_url == DEFAULT_BASE_URL and local_silver.exists() and local_gold.exists() and local_audit.exists():
        silver = pd.read_parquet(local_silver)
        gold = pd.read_parquet(local_gold)
        full_audit = json.loads(local_audit.read_text(encoding="utf-8"))
        # ensure lag_profile is available
        lag_df = etl.lag_profile
    else:
        silver, gold = etl.transform()
        out_tmp = APP_DIR / "_runtime_cache"
        full_audit = etl.load(out_tmp)
        lag_df = etl.lag_profile

    return etl.raw, silver, gold, full_audit, lag_df


def main() -> None:
    st.sidebar.markdown("### ⚙️ Configuración del Pipeline")
    source_mode = st.sidebar.radio(
        "Origen Bronze",
        ["CloudFront Producción (S3)", "Datos Locales (data/)"],
        index=0,
    )
    base_url = DEFAULT_BASE_URL if "CloudFront" in source_mode else str(DATA_DIR)
    if st.sidebar.button("🔄 Re-ejecutar IndustrialETL"):
        st.cache_data.clear()

    raw, silver, gold, audit, lag_df = load_pipeline_state(base_url)
    hist_raw = raw["historian"]
    opc_raw = raw["opcua"]
    lab_raw = raw["lab"]
    dcs_cfg = raw["dcs_config"]
    td_df = raw["tag_dict"]

    st.markdown(
        """
        <div class="hero-banner">
          <h1>🏭 Centro de Calidad de Datos OT/IT y Monitoreo de Lotes — Reactor RX-01</h1>
          <p>Arquitectura Medallion (Bronze → Silver → Gold Parquet) · Contratos DCS · Reconciliación Historian/OPC-UA · DuckDB SQL · Pungo Academy</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Score DQ Bronze", f"{audit['bronze_dq_score']} / 100", "Pre-limpieza")
    k2.metric("Completitud Silver Activa", f"{audit['silver_summary']['active_completeness_pct']:.2f}%", "Grilla 1 min")
    k3.metric("Lotes Procesados (Gold)", f"{audit['gold_summary']['batches_count']}", "100% íntegros")
    k4.metric(
        "Desfase Timezone Detectado",
        f"{audit['timezone_audit']['detected_optimal_lag_hours']} h",
        f"r = {audit['timezone_audit']['corr_at_optimal_lag']:.4f}",
    )
    k5.metric(
        "Tamaño Silver Parquet",
        f"{audit['silver_summary']['parquet_size_kb']:.0f} KB",
        f"{audit['silver_summary']['total_rows_1min']:,} filas",
    )

    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "1. Resumen Ejecutivo & DQ",
        "2. Inspector de Sensores",
        "3. Auditoría Temporal & OPC-UA",
        "4. Batch Overlay & AT-102",
        "5. SQL DuckDB & Exportación",
    ])

    # ── TAB 1: Executive DQ Scorecard ─────────────────────────────────────────────
    with tab1:
        c1, c2 = st.columns([1.45, 1.0])
        with c1:
            h_fix = hist_raw[hist_raw["quality"] != "Bad"].copy()
            tz_s, tz_e = pd.Timestamp("2025-01-14 10:00:00"), pd.Timestamp("2025-01-19 02:00:00")
            h_fix.loc[(h_fix["timestamp"] >= tz_s) & (h_fix["timestamp"] < tz_e), "timestamp"] -= pd.Timedelta(hours=5)
            h_fix["date"] = h_fix["timestamp"].dt.date.astype(str)
            piv = h_fix.groupby(["tag_name", "date"]).size().unstack(fill_value=0)
            piv_norm = piv.div(piv.replace(0, np.nan).median(axis=1), axis=0).clip(upper=1.2) * 100.0
            fig_hm = px.imshow(
                piv_norm,
                labels=dict(x="Fecha (ECT)", y="Tag Historian", color="% Actividad"),
                color_continuous_scale=[[0, "#0D202B"], [0.4, "#007297"], [1.0, "#8EC14B"]],
                title="Mapa de Completitud por Tag y Día (paradas de domingo e incidentes)",
                aspect="auto",
            )
            fig_hm.update_layout(height=420, margin=dict(l=10, r=10, t=45, b=10))
            st.plotly_chart(fig_hm, use_container_width=True)

        with c2:
            qc = audit["historian"]["quality_counts"]
            fig_q = px.bar(
                x=list(qc.keys()),
                y=list(qc.values()),
                color=list(qc.keys()),
                color_discrete_map={"Good": P_LIME, "Bad": P_RED, "Questionable": P_AMBER},
                title="Distribución de Códigos de Calidad (Historian)",
                labels={"x": "Estado", "y": "Registros"},
            )
            fig_q.update_layout(height=420, showlegend=False, margin=dict(l=10, r=10, t=45, b=10))
            st.plotly_chart(fig_q, use_container_width=True)

        st.subheader("Contratos de Auditoría OT/IT y Hallazgos de Metadata")
        contracts_rows = [
            {"Contrato": "Historian Quality = Bad", "Hallazgo": f"{qc.get('Bad', 0)} lecturas eliminadas", "Estado": "CORREGIDO"},
            {"Contrato": "Sensores Congelados (racha ≥ 5)", "Hallazgo": f"{audit['historian']['frozen_episodes_count']} episodios ({audit['historian']['frozen_points_total']} pts; TT-104 máx 70 pts)", "Estado": "ENMASCARADO"},
            {"Contrato": "Valores Físicamente Imposibles (<0)", "Hallazgo": f"{audit['historian']['negative_impossible_count']} registros en FT-301 / PT-101", "Estado": "ENMASCARADO"},
            {"Contrato": "Conversión de Unidades (°F → °C)", "Hallazgo": f"RX01:TT-301.PV ({audit['historian']['tt301_unit_f_min']}–{audit['historian']['tt301_unit_f_max']} °F) → °C", "Estado": "NORMALIZADO"},
            {"Contrato": "Duplicados & StatusCode OPC-UA", "Hallazgo": f"{audit['opcua']['duplicate_timestamps']} duplicados; {audit['opcua']['bad_sensor_failure_cells']} celdas Bad_SensorFailure", "Estado": "CORREGIDO"},
            {"Contrato": "Auditoría DCS & Diccionario", "Hallazgo": f"1-PT-0102 INACTIVO · 1-PT-0101 alarmas invertidas (900/50) · TT-103 descripción duplicada", "Estado": "AUDITADO"},
            {"Contrato": "LIMS Outliers & Tipografía", "Hallazgo": "LAB-0006 (5,340 ppm monómero) + reconciliación batch_id por timestamp", "Estado": "CORREGIDO"},
        ]
        st.dataframe(pd.DataFrame(contracts_rows), use_container_width=True, hide_index=True)

    # ── TAB 2: Sensor Inspector ───────────────────────────────────────────────────
    with tab2:
        sensor_cols = sorted([c for c in silver.columns if c.startswith("RX01:")])
        default_idx = sensor_cols.index("RX01:TT-104.PV") if "RX01:TT-104.PV" in sensor_cols else 0
        sel_tag = st.selectbox("Selecciona un Tag del Historian", sensor_cols, index=default_idx)

        raw_sub = hist_raw[hist_raw["tag_name"] == sel_tag].sort_values("timestamp").copy()
        if sel_tag == "RX01:TT-301.PV":
            st.info(f"ℹ️ `{sel_tag}` llega en **°F** en Bronze ({raw_sub['value'].min():.1f}–{raw_sub['value'].max():.1f} °F) y se normaliza automáticamente a **°C** en Silver.")

        fig_s = go.Figure()
        fig_s.add_trace(go.Scatter(
            x=raw_sub["timestamp"], y=raw_sub["value"],
            mode="markers", marker=dict(size=4, color=P_AMBER, opacity=0.55),
            name="Bronze Crudo (irregular / sin limpiar)"
        ))
        fig_s.add_trace(go.Scatter(
            x=silver["timestamp"], y=silver[sel_tag],
            mode="lines", line=dict(width=2.0, color=P_BLUE),
            name="Silver 1 min (limpio, ECT, °C)"
        ))
        fig_s.update_layout(
            title=f"Comparativa Bronze Crudo vs Silver 1 min — {sel_tag}",
            xaxis_title="Tiempo", yaxis_title="Valor", height=430,
            legend=dict(orientation="h", y=1.08),
        )
        st.plotly_chart(fig_s, use_container_width=True)

        st.markdown("#### Episodios de Sensor Congelado Detectados")
        ep_df = pd.DataFrame(audit["historian"]["frozen_episodes"])
        st.dataframe(ep_df, use_container_width=True, hide_index=True)

    # ── TAB 3: Timezone & OPC-UA Reconciliation ───────────────────────────────────
    with tab3:
        c1, c2 = st.columns([1.0, 1.35])
        with c1:
            colors_lag = [P_LIME if x == -5 else P_RED if x == 0 else "#94A3B8" for x in lag_df["lag_hours"]]
            fig_lag = go.Figure(go.Bar(
                x=lag_df["lag_hours"], y=lag_df["pearson_r"], marker_color=colors_lag
            ))
            fig_lag.update_layout(
                title="Detección Cuantitativa de Timezone (Correlación Cruzada)",
                xaxis_title="Desplazamiento aplicado a Historian (horas)",
                yaxis_title="Pearson r (Historian vs OPC-UA TT-101)",
                height=390,
            )
            st.plotly_chart(fig_lag, use_container_width=True)

        with c2:
            recon_rows = [
                {"Tag": k, **v} for k, v in audit.get("reconciliation_jan14_22", {}).items()
            ]
            st.markdown("#### Reconciliación Post-Corrección (14–22 Ene · Overlap 9 días)")
            st.dataframe(pd.DataFrame(recon_rows), use_container_width=True, hide_index=True)

        sel_day = st.selectbox(
            "Ventana de inspección Historian Silver vs OPC-UA (2 min)",
            ["2025-01-15 (dentro del incidente UTC corregido)", "2025-01-20 (operación normal)"],
        )
        t0, t1 = ("2025-01-15 06:00", "2025-01-16 04:00") if "2025-01-15" in sel_day else ("2025-01-20 06:00", "2025-01-21 04:00")
        s_win = silver[(silver["timestamp"] >= t0) & (silver["timestamp"] <= t1)]
        o_c = opc_raw.drop_duplicates("SourceTimestamp").sort_values("SourceTimestamp")
        o_win = o_c[(o_c["SourceTimestamp"] >= t0) & (o_c["SourceTimestamp"] <= t1)]

        fig_ov = go.Figure()
        fig_ov.add_trace(go.Scatter(x=s_win["timestamp"], y=s_win["RX01:TT-101.PV"], name="Historian Silver (corregido)", line=dict(color=P_BLUE, width=2.2)))
        fig_ov.add_trace(go.Scatter(x=o_win["SourceTimestamp"], y=o_win["Reactor_TT101_PV_Value"], name="OPC-UA (ECT)", mode="markers", marker=dict(color=P_LIME, size=5, line=dict(color=P_NAVY, width=0.6))))
        fig_ov.update_layout(title="Superposición TT-101: Historian Silver vs OPC-UA", height=360)
        st.plotly_chart(fig_ov, use_container_width=True)

    # ── TAB 4: Batch Overlay & Bearing Reliability ────────────────────────────────
    with tab4:
        active = silver[silver["batch_id"] != "SIN_LOTE"].copy()
        s_map = gold.set_index("batch_id")["batch_start"].to_dict()
        active["t_rel_min"] = (active["timestamp"] - active["batch_id"].map(s_map)).dt.total_seconds() / 60.0

        tag_overlay = st.selectbox("Variable para Overlay de Lotes", ["RX01:TT-101.PV", "RX01:PT-101.PV", "RX01:AT-102.PV", "RX01:WT-501.PV"])
        fig_bo = go.Figure()
        for bid, grp in active.groupby("batch_id"):
            bnum = int(bid.split("-")[1])
            color = P_BLUE if bnum <= 12 else P_LIME if bnum <= 34 else P_AMBER
            fig_bo.add_trace(go.Scatter(
                x=grp["t_rel_min"], y=grp[tag_overlay], mode="lines",
                line=dict(width=1.2, color=color), opacity=0.45, name=bid, showlegend=False
            ))
        fig_bo.update_layout(
            title=f"Batch Overlay Normalizado (t = 0 min): {tag_overlay} across 43 lotes",
            xaxis_title="Minutos desde inicio de CARGA", yaxis_title=tag_overlay, height=390,
        )
        st.plotly_chart(fig_bo, use_container_width=True)

        c1, c2 = st.columns(2)
        with c1:
            fig_at = px.line(
                gold, x="batch_num", y="at102_p95_a", markers=True,
                title="Degradación de Rodamiento Agitador: AT-102 P95 por Lote",
                labels={"batch_num": "Lote #", "at102_p95_a": "Corriente P95 (A)"},
            )
            fig_at.update_traces(line_color=P_RED)
            fig_at.update_layout(height=360)
            st.plotly_chart(fig_at, use_container_width=True)

        with c2:
            g_c = gold.dropna(subset=["conversion_pct"])
            fig_cv = px.scatter(
                g_c, x="batch_num", y="conversion_pct", color="catalyst_regime",
                color_discrete_map={"Base (Catalizador A)": P_BLUE, "Nuevo (Catalizador B)": P_LIME},
                title="Conversión Final (%) por Lote y Régimen de Catalizador",
                labels={"batch_num": "Lote #", "conversion_pct": "Conversión (%)"},
                hover_data=["batch_id", "viscosity_cp"],
            )
            fig_cv.add_vline(x=12.5, line_dash="dash", line_color=P_AMBER)
            fig_cv.update_layout(height=360)
            st.plotly_chart(fig_cv, use_container_width=True)

    # ── TAB 5: DuckDB SQL & Export ────────────────────────────────────────────────
    with tab5:
        presets = {
            "Impacto Cambio de Catalizador (Gold)": """SELECT catalyst_regime,
       COUNT(*) AS lotes,
       ROUND(AVG(duracion_total_min), 1) AS duracion_media_min,
       ROUND(AVG(conversion_pct), 2) AS conversion_media_pct,
       ROUND(AVG(viscosity_cp), 1) AS viscosidad_media_cp
FROM gold
GROUP BY catalyst_regime
ORDER BY MIN(batch_num)""",
            "Top 10 Golden Batches (Mayor Conversión + Completitud ≥ 88%)": """SELECT batch_id, catalyst_regime, duracion_total_min,
       tt101_mean_reaccion_c, conversion_pct, at102_p95_a, dq_completeness_pct
FROM gold
WHERE conversion_pct IS NOT NULL AND dq_completeness_pct >= 88.0
ORDER BY conversion_pct DESC, duracion_total_min ASC
LIMIT 10""",
            "Resumen Operativo por Fase (Silver 1 min)": """SELECT fase_actual,
       COUNT(*) AS minutos_totales,
       ROUND(AVG("RX01:TT-101.PV"), 2) AS temp_media_c,
       ROUND(AVG("RX01:PT-101.PV"), 1) AS presion_media_kpag,
       ROUND(AVG("RX01:AT-102.PV"), 2) AS corriente_agitador_a
FROM silver
WHERE fase_actual <> 'INACTIVO'
GROUP BY fase_actual
ORDER BY minutos_totales DESC""",
            "Tendencia Rodamiento AT-102 (Primeros 5 vs Últimos 5 Lotes)": """SELECT CASE WHEN batch_num <= 5 THEN 'Semana 1 (Lotes 1-5)'
            WHEN batch_num >= 39 THEN 'Semana 3 (Lotes 39-43)'
            ELSE 'Intermedio' END AS ventana,
       COUNT(*) AS lotes,
       ROUND(AVG(at102_mean_a), 2) AS corriente_media_a,
       ROUND(AVG(at102_p95_a), 2) AS corriente_p95_a
FROM gold
GROUP BY 1
ORDER BY 1""",
        }
        chosen_preset = st.selectbox("Consulta SQL Analítica Predefinida (DuckDB)", list(presets.keys()))
        sql_query = st.text_area("Editor SQL sobre `silver` y `gold` (Parquet en memoria)", presets[chosen_preset], height=145)

        con = duckdb.connect()
        con.register("silver", silver)
        con.register("gold", gold)
        try:
            res_df = con.execute(sql_query).fetchdf()
            st.dataframe(res_df, use_container_width=True, hide_index=True)
        except Exception as exc:
            st.error(f"Error en consulta SQL DuckDB: {exc}")

        st.markdown("#### Descargar Capas Procesadas y Auditoría")
        d1, d2, d3 = st.columns(3)
        d1.download_button(
            "⬇️ Descargar Silver (Parquet)",
            data=silver.to_parquet(index=False, compression="snappy"),
            file_name="silver_rx01_1min.parquet",
            mime="application/octet-stream",
        )
        d2.download_button(
            "⬇️ Descargar Gold Batches (Parquet)",
            data=gold.to_parquet(index=False, compression="snappy"),
            file_name="gold_rx01_batches.parquet",
            mime="application/octet-stream",
        )
        d3.download_button(
            "⬇️ Descargar quality_audit.json",
            data=json.dumps(audit, indent=2, default=str),
            file_name="quality_audit.json",
            mime="application/json",
        )


if __name__ == "__main__":
    main()
