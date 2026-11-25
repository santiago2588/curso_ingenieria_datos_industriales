"""
IndustrialETL: Modular Bronze -> Silver -> Gold Medallion ETL Pipeline
for Pungo Academy — Ingeniería de Datos Industriales (Course ID 19).

Processes 6 heterogeneous OT/IT data sources from Batch Reactor RX-01:
1. PI/Aveva Historian compressed telemetry (long format, irregular timestamps)
2. OPC-UA Server export (wide format, 2-min regular grid, StatusCodes)
3. DCS tag configuration & alarm metadata
4. LIMS laboratory results (low-frequency batch quality)
5. Batch events / Sequence of Events (SOE)
6. Central tag dictionary (cross-system Rosetta Stone)
"""

from __future__ import annotations

import hashlib
import json
import pathlib
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import duckdb
import numpy as np
import pandas as pd

DEFAULT_BASE_URL = "https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng"

HIST_TO_OPCUA_SHORT = {
    "RX01:TT-101.PV": "TT101",
    "RX01:TT-103.PV": "TT103",
    "RX01:TT-104.PV": "TT104",
    "RX01:PT-101.PV": "PT101",
    "RX01:LT-101.PV": "LT101",
    "RX01:WT-501.PV": "WT501",
    "RX01:AT-101.PV": "AT101",
    "RX01:AT-102.PV": "AT102",
    "RX01:XV-301.PV": "XV301",
    "RX01:FT-301.PV": "FT301",
}

NON_NEGATIVE_TAGS = [
    "RX01:FT-201.PV",
    "RX01:FT-202.PV",
    "RX01:FT-203.PV",
    "RX01:FT-301.PV",
    "RX01:FT-501.PV",
    "RX01:PT-101.PV",
    "RX01:LT-101.PV",
    "RX01:WT-501.PV",
    "RX01:AT-101.PV",
    "RX01:AT-102.PV",
    "RX01:XV-301.PV",
]

STEP_HOLD_TAGS = {"RX01:XV-301.PV"}


def detect_frozen_episodes(df_hist: pd.DataFrame, min_consecutive: int = 5) -> pd.DataFrame:
    """Detect runs of >= min_consecutive identical consecutive values per Historian tag."""
    episodes: List[Dict[str, Any]] = []
    for tag, grp in df_hist.groupby("tag_name"):
        g = grp.sort_values("timestamp").reset_index(drop=True)
        vals = g["value"].to_numpy()
        n = len(vals)
        i = 0
        while i < n:
            j = i + 1
            while j < n and vals[j] == vals[i] and not np.isnan(vals[i]):
                j += 1
            if j - i >= min_consecutive:
                episodes.append({
                    "tag": tag,
                    "frozen_value": float(vals[i]),
                    "streak_length": int(j - i),
                    "start_time": g.loc[i, "timestamp"].isoformat(),
                    "end_time": g.loc[j - 1, "timestamp"].isoformat(),
                    "duration_min": round(
                        (g.loc[j - 1, "timestamp"] - g.loc[i, "timestamp"]).total_seconds() / 60.0, 2
                    ),
                })
            i = j
    return pd.DataFrame(episodes)


@dataclass
class IndustrialETL:
    """Reusable Medallion ETL pipeline for multi-source industrial plant data."""

    base_url: str = DEFAULT_BASE_URL
    config: Dict[str, Any] = field(default_factory=lambda: {
        "resample_freq": "1min",
        "frozen_min_consecutive": 5,
        "max_interp_gap_min": 120,
        "lims_asof_tolerance": "4h",
        "local_tz": "America/Guayaquil",
        "tz_detect_start": "2025-01-14 08:00:00",
        "tz_detect_end": "2025-01-19 04:00:00",
        "tz_window_start": "2025-01-14 10:00:00",
        "tz_window_end": "2025-01-19 02:00:00",
        "tz_correction_hours": -5,
        "catalyst_change_batch_num": 13,
    })

    raw: Optional[Dict[str, pd.DataFrame]] = None
    audit: Optional[Dict[str, Any]] = None
    silver: Optional[pd.DataFrame] = None
    gold_batches: Optional[pd.DataFrame] = None
    reconciliation: Optional[Dict[str, Any]] = None
    lag_profile: Optional[pd.DataFrame] = None

    def extract(self) -> Dict[str, pd.DataFrame]:
        """Bronze Layer: read all 6 raw industrial sources without modification."""
        base = str(self.base_url).rstrip("/")
        raw: Dict[str, pd.DataFrame] = {
            "historian": pd.read_csv(f"{base}/historian_compressed.csv", parse_dates=["timestamp"]),
            "opcua": pd.read_csv(f"{base}/opcua_export.csv", parse_dates=["SourceTimestamp", "ServerTimestamp"]),
            "dcs_config": pd.read_csv(f"{base}/dcs_tag_config.csv"),
            "lab": pd.read_csv(f"{base}/lims_lab_results.csv", parse_dates=["sample_time", "entry_time", "analysis_time"]),
            "events": pd.read_csv(f"{base}/batch_events.csv", parse_dates=["event_time"]),
            "tag_dict": pd.read_csv(f"{base}/tag_dictionary.csv"),
        }
        bronze_manifest = {}
        for name, df in raw.items():
            sig = hashlib.sha256(pd.util.hash_pandas_object(df, index=True).to_numpy().tobytes()).hexdigest()[:16]
            bronze_manifest[name] = {
                "rows": int(len(df)),
                "cols": int(df.shape[1]),
                "sha256_prefix": sig,
            }
        self.raw = raw
        self._bronze_manifest = bronze_manifest
        return raw

    def _compute_timezone_lag_profile(self, hist: pd.DataFrame, opc: pd.DataFrame) -> Tuple[pd.DataFrame, int, float, float]:
        """Detect UTC vs ECT offset quantitatively via cross-correlation against OPC-UA."""
        o_c = opc.drop_duplicates("SourceTimestamp").sort_values("SourceTimestamp").set_index("SourceTimestamp")
        win_start = pd.Timestamp(self.config["tz_detect_start"])
        win_end = pd.Timestamp(self.config["tz_detect_end"])
        o_win = o_c.loc[win_start:win_end, "Reactor_TT101_PV_Value"].dropna()

        h_sub = hist[(hist["tag_name"] == "RX01:TT-101.PV") & (hist["quality"] != "Bad")].sort_values("timestamp").copy()
        frozen_df = detect_frozen_episodes(h_sub, self.config["frozen_min_consecutive"])
        if len(frozen_df) > 0:
            for _, ep in frozen_df.iterrows():
                h_sub = h_sub[
                    ~((h_sub["timestamp"] >= pd.Timestamp(ep["start_time"]))
                      & (h_sub["timestamp"] <= pd.Timestamp(ep["end_time"])))
                ]

        t_h = h_sub["timestamp"].astype("int64").to_numpy() / 1e9
        v_h = h_sub["value"].to_numpy()
        t_o = o_win.index.astype("int64").to_numpy() / 1e9
        v_o = o_win.to_numpy()

        rows = []
        for lag_h in range(-8, 9):
            ih = np.interp(t_o - lag_h * 3600.0, t_h, v_h)
            r = float(np.corrcoef(ih, v_o)[0, 1])
            rows.append({"lag_hours": lag_h, "pearson_r": round(r, 4)})
        lag_df = pd.DataFrame(rows)
        best_row = lag_df.loc[lag_df["pearson_r"].idxmax()]
        zero_row = lag_df.loc[lag_df["lag_hours"] == 0].iloc[0]
        return lag_df, int(best_row["lag_hours"]), float(best_row["pearson_r"]), float(zero_row["pearson_r"])

    def validate(self) -> Dict[str, Any]:
        """Run declarative DCS & OT/IT Data Quality Contracts without mutating Bronze."""
        if self.raw is None:
            raise RuntimeError("Call extract() before validate().")

        hist = self.raw["historian"]
        opc = self.raw["opcua"]
        dcs = self.raw["dcs_config"]
        lab = self.raw["lab"]
        events = self.raw["events"]
        td = self.raw["tag_dict"]

        # 1. Historian quality & frozen & impossible negatives
        q_counts = {str(k): int(v) for k, v in hist["quality"].value_counts().items()}
        hist_non_bad = hist[hist["quality"] != "Bad"]
        frozen_df = detect_frozen_episodes(hist_non_bad, self.config["frozen_min_consecutive"])
        neg_mask = hist_non_bad["tag_name"].isin(NON_NEGATIVE_TAGS) & (hist_non_bad["value"] < 0)

        # 2. Metadata & DCS contract checks
        inactive_dcs = dcs[dcs["Status"] != "ACTIVO"]["TagName"].tolist()
        inverted_alarms = dcs[dcs["AlarmLo"] > dcs["AlarmHi"]][["TagName", "AlarmLo", "AlarmHi"]].to_dict("records")
        f_tags = dcs[dcs["EngUnits"] == "°F"]["TagName"].tolist()
        tt301_vals = hist[hist["tag_name"] == "RX01:TT-301.PV"]["value"]
        td_dups = td[td.duplicated("description", keep=False)][["tag_id", "description"]].to_dict("records")

        hist_only = td[td["historian_name"].notna() & td["opcua_node"].isna()]["tag_id"].tolist()
        opc_only = td[td["historian_name"].isna() & td["opcua_node"].notna()]["tag_id"].tolist()
        shared_tags = td[td["historian_name"].notna() & td["opcua_node"].notna()]["tag_id"].tolist()

        # 3. OPC-UA duplicates & StatusCodes
        opc_dups = int(opc["SourceTimestamp"].duplicated().sum())
        opc_status_issues: Dict[str, Dict[str, int]] = {}
        total_opc_bad = 0
        total_opc_unc = 0
        for col in [c for c in opc.columns if c.endswith("StatusCode")]:
            vc = {str(k): int(v) for k, v in opc[col].value_counts().items() if k != "Good"}
            if vc:
                opc_status_issues[col] = vc
                total_opc_bad += vc.get("Bad_SensorFailure", 0)
                total_opc_unc += vc.get("Uncertain_LastUsableValue", 0)

        # 4. Timezone offset detection (Historian vs OPC-UA & Batch vs LIMS)
        lag_df, best_lag_h, best_r, zero_r = self._compute_timezone_lag_profile(hist, opc)
        self.lag_profile = lag_df

        starts = events[(events["event_type"] == "PHASE_START") & (events["phase"] == "CARGA")].drop_duplicates("batch_id")
        lab_first = lab.groupby("batch_id")["sample_time"].min().reset_index()
        bl_check = starts.merge(lab_first, on="batch_id")
        bl_check["lag_h"] = (bl_check["sample_time"] - bl_check["event_time"]).dt.total_seconds() / 3600.0
        neg_lag_batches = bl_check[bl_check["lag_h"] < 0]["batch_id"].tolist()

        # 5. LIMS outliers (IQR x3) & status & batch_id mismatch audit
        lab_num_cols = ["conversion_pct", "solids_content_pct", "viscosity_cP", "pH", "particle_size_nm", "residual_monomer_ppm"]
        lab_outliers = []
        for col in lab_num_cols:
            s = lab[col].dropna()
            q1, q3 = s.quantile(0.25), s.quantile(0.75)
            iqr = q3 - q1
            lo, hi = q1 - 3 * iqr, q3 + 3 * iqr
            bad_rows = lab[(lab[col] < lo) | (lab[col] > hi)]
            for _, r in bad_rows.iterrows():
                lab_outliers.append({
                    "sample_id": r["sample_id"],
                    "batch_id": r["batch_id"],
                    "column": col,
                    "value": float(r[col]),
                    "iqr_upper": round(float(hi), 2),
                })

        # Compute composite Bronze DQ score (0-100)
        penalties = (
            min(15.0, 100.0 * q_counts.get("Bad", 0) / len(hist) * 3.0)
            + min(12.0, len(frozen_df) * 1.0)
            + min(8.0, int(neg_mask.sum()) * 1.2)
            + (15.0 if best_lag_h != 0 else 0.0)
            + min(5.0, opc_dups * 0.25)
            + min(8.0, len(inverted_alarms) * 3.0 + len(td_dups) * 1.5)
            + min(8.0, len(lab_outliers) * 4.0)
        )
        bronze_dq_score = round(max(0.0, 100.0 - penalties), 1)

        audit: Dict[str, Any] = {
            "bronze_manifest": getattr(self, "_bronze_manifest", {}),
            "historian": {
                "total_rows": int(len(hist)),
                "quality_counts": q_counts,
                "frozen_episodes_count": int(len(frozen_df)),
                "frozen_points_total": int(frozen_df["streak_length"].sum()) if len(frozen_df) else 0,
                "frozen_episodes": frozen_df.to_dict("records"),
                "negative_impossible_count": int(neg_mask.sum()),
                "tt301_unit_f_min": round(float(tt301_vals.min()), 2),
                "tt301_unit_f_max": round(float(tt301_vals.max()), 2),
            },
            "opcua": {
                "total_rows": int(len(opc)),
                "duplicate_timestamps": opc_dups,
                "bad_sensor_failure_cells": int(total_opc_bad),
                "uncertain_cells": int(total_opc_unc),
                "status_issues_by_column": opc_status_issues,
            },
            "metadata_contracts": {
                "dcs_total_tags": int(len(dcs)),
                "dcs_inactive_tags": inactive_dcs,
                "dcs_inverted_alarms": inverted_alarms,
                "dcs_fahrenheit_tags": f_tags,
                "tag_dict_total": int(len(td)),
                "tag_dict_historian_only": hist_only,
                "tag_dict_opcua_only": opc_only,
                "tag_dict_shared": shared_tags,
                "tag_dict_duplicate_descriptions": td_dups,
            },
            "timezone_audit": {
                "detected_optimal_lag_hours": best_lag_h,
                "corr_at_lag_0": round(zero_r, 4),
                "corr_at_optimal_lag": round(best_r, 4),
                "batch_vs_lims_negative_lag_batches": neg_lag_batches,
            },
            "lims_audit": {
                "total_samples": int(len(lab)),
                "status_counts": {str(k): int(v) for k, v in lab["status"].value_counts().items()},
                "missing_by_col": {c: int(lab[c].isna().sum()) for c in lab_num_cols},
                "iqr3_outliers": lab_outliers,
            },
            "bronze_dq_score": bronze_dq_score,
        }
        self.audit = audit
        return audit

    def transform(self) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """
        Execute deterministic 9-step Medallion Silver & Gold transformations:
        1. Metadata unit conversion (RX01:TT-301.PV °F -> °C)
        2. Timezone correction (-5h on [2025-01-14 10:00, 2025-01-19 02:00)) + tz-aware UTC
        3. Historian Bad drop & OPC-UA Bad_SensorFailure -> NaN
        4. OPC-UA timestamp deduplication
        5. Frozen sensor masking (>= 5 consecutive identical Historian values -> NaN)
        6. Physical range enforcement (impossible negatives -> NaN, DCS bounds audit)
        7. Signal-aware 1-min resampling (bin-mean + bounded interp for analog; ffill for valve)
        8. Historian + OPC-UA reconciliation & merge (adding AIT101, TT105, PDT301)
        9. Backward merge_asof LIMS (zero leakage) + exact PHASE_START..PHASE_END batch mapping
        """
        if self.raw is None:
            raise RuntimeError("Call extract() before transform().")

        hist = self.raw["historian"].copy()
        opc = self.raw["opcua"].copy()
        lab = self.raw["lab"].copy()
        events = self.raw["events"].copy()
        dcs = self.raw["dcs_config"].copy()

        # Step 1: Convert RX01:TT-301.PV from °F to °C using dcs_tag_config unit metadata
        m_301 = hist["tag_name"] == "RX01:TT-301.PV"
        hist.loc[m_301, "value"] = (hist.loc[m_301, "value"] - 32.0) * (5.0 / 9.0)

        # Step 2: Timezone correction (-5h UTC misconfiguration window in Historian & Events)
        tz_start = pd.Timestamp(self.config["tz_window_start"])
        tz_end = pd.Timestamp(self.config["tz_window_end"])
        delta_h = pd.Timedelta(hours=int(self.config["tz_correction_hours"]))

        m_h_tz = (hist["timestamp"] >= tz_start) & (hist["timestamp"] < tz_end)
        hist.loc[m_h_tz, "timestamp"] += delta_h
        m_e_tz = (events["event_time"] >= tz_start) & (events["event_time"] < tz_end)
        events.loc[m_e_tz, "event_time"] += delta_h

        # Step 3: Quality filtering
        hist = hist[hist["quality"] != "Bad"].copy()
        for col in [c for c in opc.columns if c.endswith("_StatusCode")]:
            val_col = col.replace("_StatusCode", "_Value")
            if val_col in opc.columns:
                opc.loc[opc[col] == "Bad_SensorFailure", val_col] = np.nan

        # Step 4: OPC-UA timestamp deduplication
        opc = opc.sort_values(["SourceTimestamp", "ServerTimestamp"]).drop_duplicates(
            subset=["SourceTimestamp"], keep="first"
        ).copy()

        # Step 5: Frozen sensor masking in Historian (mask to NaN, keeping timestamps for gap awareness)
        frozen_df = detect_frozen_episodes(hist, self.config["frozen_min_consecutive"])
        if len(frozen_df) > 0:
            for _, ep in frozen_df.iterrows():
                m_ep = (
                    (hist["tag_name"] == ep["tag"])
                    & (hist["timestamp"] >= pd.Timestamp(ep["start_time"]))
                    & (hist["timestamp"] <= pd.Timestamp(ep["end_time"]))
                )
                hist.loc[m_ep, "value"] = np.nan

        # Step 6: Physical range enforcement (negatives on flow/pressure/level/weight/agitator -> NaN)
        m_neg = hist["tag_name"].isin(NON_NEGATIVE_TAGS) & (hist["value"] < 0)
        hist.loc[m_neg, "value"] = np.nan
        # Also clip/mask out-of-DCS RangeHigh spikes on PT-101/LT-101/TT-103/XV-301 if extreme
        dcs_bounds = dcs[dcs["Status"] == "ACTIVO"].set_index("TagName")[["RangeLow", "RangeHigh", "EngUnits"]].to_dict("index")
        td_map = self.raw["tag_dict"].dropna(subset=["historian_name", "dcs_name"]).set_index("historian_name")["dcs_name"].to_dict()
        for htag, dname in td_map.items():
            if dname in dcs_bounds:
                lo = dcs_bounds[dname]["RangeLow"]
                hi = dcs_bounds[dname]["RangeHigh"]
                if dcs_bounds[dname]["EngUnits"] == "°F":
                    lo, hi = (lo - 32.0) * 5.0 / 9.0, (hi - 32.0) * 5.0 / 9.0
                m_oob = (hist["tag_name"] == htag) & ((hist["value"] < lo - 1e-6) | (hist["value"] > hi + 1e-6))
                hist.loc[m_oob, "value"] = np.nan

        # Step 7: Signal-aware resampling onto unified 1-min grid (mean per bin -> bounded interp/ffill)
        freq = self.config["resample_freq"]
        max_gap = int(self.config["max_interp_gap_min"])
        t_min = hist["timestamp"].min().floor(freq)
        t_max = hist["timestamp"].max().ceil(freq)
        full_grid = pd.date_range(t_min, t_max, freq=freq, name="timestamp")

        wide_cols: Dict[str, pd.Series] = {}
        for tag in sorted(hist["tag_name"].unique()):
            sub = hist[hist["tag_name"] == tag].sort_values("timestamp")
            s = sub.set_index("timestamp")["value"]
            if tag in STEP_HOLD_TAGS:
                binned = s.resample(freq).last().reindex(full_grid)
                wide_cols[tag] = binned.ffill(limit=max_gap)
            else:
                binned = s.resample(freq).mean().reindex(full_grid)
                wide_cols[tag] = binned.interpolate(method="time", limit=max_gap, limit_area="inside")

        silver = pd.DataFrame(wide_cols, index=full_grid)

        # Prepare OPC-UA wide columns at 1-min
        opc_idx = opc.set_index("SourceTimestamp")
        opc_val_cols = [c for c in opc_idx.columns if c.endswith("_Value")]
        opc_clean = opc_idx[opc_val_cols].copy()
        opc_clean.columns = [f"OPCUA:{c.replace('Reactor_', '').replace('_PV_Value', '')}" for c in opc_val_cols]
        opc_1min = opc_clean.resample(freq).mean().reindex(full_grid).interpolate(method="time", limit=10, limit_area="inside")

        # Step 8: Reconciliation metrics on overlap + append OPC-UA-only tags
        recon: Dict[str, Any] = {}
        for htag, short in HIST_TO_OPCUA_SHORT.items():
            ocol = f"OPCUA:{short}"
            if htag in silver.columns and ocol in opc_1min.columns:
                pair = pd.concat([silver[htag].rename("h"), opc_1min[ocol].rename("o")], axis=1).dropna()
                if len(pair) > 50:
                    diff = pair["h"] - pair["o"]
                    recon[short] = {
                        "overlap_points": int(len(pair)),
                        "pearson_r": round(float(pair["h"].corr(pair["o"])), 4),
                        "mean_diff": round(float(diff.mean()), 4),
                        "rmse": round(float(np.sqrt(np.mean(diff ** 2))), 4),
                    }
        self.reconciliation = recon

        for opc_only_col in ["OPCUA:AIT101", "OPCUA:TT105", "OPCUA:PDT301"]:
            if opc_only_col in opc_1min.columns:
                silver[opc_only_col] = opc_1min[opc_only_col]

        # Step 9a: Assign exact batch_id and fase_actual using paired PHASE_START .. PHASE_END intervals
        silver_df = silver.reset_index()
        silver_df["batch_id"] = "SIN_LOTE"
        silver_df["fase_actual"] = "INACTIVO"

        starts = (
            events[events["event_type"] == "PHASE_START"]
            .sort_values("event_time")
            .drop_duplicates(["batch_id", "phase"], keep="first")[["batch_id", "phase", "event_time"]]
        )
        ends = (
            events[events["event_type"] == "PHASE_END"]
            .sort_values("event_time")
            .drop_duplicates(["batch_id", "phase"], keep="last")[["batch_id", "phase", "event_time"]]
        )
        intervals = starts.merge(ends, on=["batch_id", "phase"], suffixes=("_start", "_end")).sort_values("event_time_start")
        ts_np = silver_df["timestamp"].to_numpy()
        for _, iv in intervals.iterrows():
            m_iv = (ts_np >= np.datetime64(iv["event_time_start"])) & (ts_np <= np.datetime64(iv["event_time_end"]))
            silver_df.loc[m_iv, "batch_id"] = iv["batch_id"]
            silver_df.loc[m_iv, "fase_actual"] = iv["phase"]

        # Step 9b: Reconcile LIMS batch_id typos by sample_time against true batch windows & backward merge_asof
        batch_windows = (
            intervals.groupby("batch_id")
            .agg(b_start=("event_time_start", "min"), b_end=("event_time_end", "max"))
            .reset_index()
            .sort_values("b_start")
        )

        # Keep clean approved / latest lab results for backward point-in-time merge
        lab_clean = lab.copy()
        # Reconcile batch_id using true time window if sample_time lies outside its recorded batch_id
        true_bids = []
        for _, lr in lab_clean.iterrows():
            st = lr["sample_time"]
            hit = batch_windows[(batch_windows["b_start"] <= st) & (st <= batch_windows["b_end"])]
            true_bids.append(hit.iloc[0]["batch_id"] if len(hit) > 0 else lr["batch_id"])
        lab_clean["batch_id_reconciled"] = true_bids
        # Remove IQR*3 impossible transcription outlier (5340 ppm -> NaN)
        rm_col = "residual_monomer_ppm"
        q1, q3 = lab_clean[rm_col].quantile(0.25), lab_clean[rm_col].quantile(0.75)
        lab_clean.loc[lab_clean[rm_col] > q3 + 3 * (q3 - q1), rm_col] = np.nan

        lab_for_asof = (
            lab_clean[lab_clean["status"] == "Aprobado"]
            .sort_values("sample_time")
            .rename(columns={
                "sample_time": "timestamp",
                "conversion_pct": "lab_conversion_pct",
                "solids_content_pct": "lab_solids_pct",
                "viscosity_cP": "lab_viscosity_cp",
                "pH": "lab_ph",
                "residual_monomer_ppm": "lab_residual_monomer_ppm",
            })[["timestamp", "lab_conversion_pct", "lab_solids_pct", "lab_viscosity_cp", "lab_ph", "lab_residual_monomer_ppm"]]
        )

        silver_df = pd.merge_asof(
            silver_df.sort_values("timestamp"),
            lab_for_asof,
            on="timestamp",
            direction="backward",
            tolerance=pd.Timedelta(self.config["lims_asof_tolerance"]),
        )
        # Do not attach prior batch's lab results onto INACTIVO shutdown rows
        inact = silver_df["batch_id"] == "SIN_LOTE"
        for c in ["lab_conversion_pct", "lab_solids_pct", "lab_viscosity_cp", "lab_ph", "lab_residual_monomer_ppm"]:
            silver_df.loc[inact, c] = np.nan

        # Add explicit timezone-aware UTC column (keeping naive/local ECT timestamp + explicit UTC)
        local_ts = silver_df["timestamp"].dt.tz_localize(self.config["local_tz"])
        silver_df["timestamp_utc"] = local_ts.dt.tz_convert("UTC")

        # ── Build Gold Layer (1 row per batch across all 43 batches) ────────────────
        batch_rows = []
        sensor_cols = [c for c in silver_df.columns if c.startswith("RX01:")]
        for _, bw in batch_windows.iterrows():
            bid = bw["batch_id"]
            b_num = int(bid.split("-")[1])
            sub = silver_df[silver_df["batch_id"] == bid]
            reac = sub[sub["fase_actual"] == "REACCION"]
            iv_b = intervals[intervals["batch_id"] == bid].set_index("phase")

            def phase_min(ph: str) -> float:
                if ph not in iv_b.index:
                    return 0.0
                return round((iv_b.loc[ph, "event_time_end"] - iv_b.loc[ph, "event_time_start"]).total_seconds() / 60.0, 1)

            # Final batch LIMS (prefer Fin Mantenimiento, else last sample for reconciled batch)
            l_sub = lab_clean[lab_clean["batch_id_reconciled"] == bid].sort_values("sample_time")
            l_end = l_sub[l_sub["sample_point"] == "Reactor - Fin Mantenimiento"]
            l_row = l_end.iloc[-1] if len(l_end) else (l_sub.iloc[-1] if len(l_sub) else None)

            comp_pct = round(float(100.0 * sub[sensor_cols].notna().mean().mean()), 2) if len(sub) else 0.0
            batch_rows.append({
                "batch_id": bid,
                "batch_num": b_num,
                "catalyst_regime": "Nuevo (Catalizador B)" if b_num >= int(self.config["catalyst_change_batch_num"]) else "Base (Catalizador A)",
                "batch_start": bw["b_start"],
                "batch_end": bw["b_end"],
                "duracion_total_min": round((bw["b_end"] - bw["b_start"]).total_seconds() / 60.0, 1),
                "reaccion_min": phase_min("REACCION"),
                "calentamiento_min": phase_min("CALENTAMIENTO"),
                "enfriamiento_min": phase_min("ENFRIAMIENTO"),
                "tt101_mean_reaccion_c": round(float(reac["RX01:TT-101.PV"].mean()), 2) if len(reac) else np.nan,
                "tt101_max_c": round(float(sub["RX01:TT-101.PV"].max()), 2) if len(sub) else np.nan,
                "pt101_max_kpag": round(float(sub["RX01:PT-101.PV"].max()), 2) if len(sub) else np.nan,
                "at102_mean_a": round(float(sub["RX01:AT-102.PV"].mean()), 2) if len(sub) else np.nan,
                "at102_p95_a": round(float(sub["RX01:AT-102.PV"].quantile(0.95)), 2) if len(sub) else np.nan,
                "wt501_peak_kg": round(float(sub["RX01:WT-501.PV"].max()), 1) if len(sub) else np.nan,
                "conversion_pct": round(float(l_row["conversion_pct"]), 2) if l_row is not None and pd.notna(l_row["conversion_pct"]) else np.nan,
                "viscosity_cp": round(float(l_row["viscosity_cP"]), 1) if l_row is not None and pd.notna(l_row["viscosity_cP"]) else np.nan,
                "residual_monomer_ppm": round(float(l_row["residual_monomer_ppm"]), 1) if l_row is not None and pd.notna(l_row["residual_monomer_ppm"]) else np.nan,
                "dq_completeness_pct": comp_pct,
            })

        gold_batches = pd.DataFrame(batch_rows)
        self.silver = silver_df
        self.gold_batches = gold_batches
        return silver_df, gold_batches

    def load(self, output_dir: str | pathlib.Path) -> Dict[str, Any]:
        """Persist Silver & Gold Snappy Parquet layers plus JSON quality audit."""
        if self.silver is None or self.gold_batches is None:
            raise RuntimeError("Call transform() before load().")
        out = pathlib.Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        silver_pq = out / "silver_rx01_1min.parquet"
        gold_pq = out / "gold_rx01_batches.parquet"
        audit_json = out / "quality_audit.json"

        self.silver.to_parquet(silver_pq, index=False, compression="snappy")
        self.gold_batches.to_parquet(gold_pq, index=False, compression="snappy")

        # Update audit with Silver/Gold summary
        active_rows = self.silver[self.silver["batch_id"] != "SIN_LOTE"]
        sensor_cols = [c for c in self.silver.columns if c.startswith("RX01:")]
        silver_comp = round(float(100.0 * active_rows[sensor_cols].notna().mean().mean()), 2)

        full_audit = {
            **(self.audit or {}),
            "reconciliation_jan14_22": self.reconciliation or {},
            "silver_summary": {
                "total_rows_1min": int(len(self.silver)),
                "active_batch_rows": int(len(active_rows)),
                "columns": int(self.silver.shape[1]),
                "active_completeness_pct": silver_comp,
                "parquet_size_kb": round(silver_pq.stat().st_size / 1024.0, 1),
            },
            "gold_summary": {
                "batches_count": int(len(self.gold_batches)),
                "parquet_size_kb": round(gold_pq.stat().st_size / 1024.0, 1),
            },
        }
        audit_json.write_text(json.dumps(full_audit, indent=2, default=str), encoding="utf-8")
        self.audit = full_audit
        return full_audit

    def run(self, output_dir: str | pathlib.Path) -> Dict[str, Any]:
        self.extract()
        self.validate()
        self.transform()
        return self.load(output_dir)


def run_duckdb_analytics(silver_pq: str | pathlib.Path, gold_pq: str | pathlib.Path) -> Dict[str, Any]:
    """Execute standard DuckDB SQL analytics directly on Parquet Silver/Gold files."""
    con = duckdb.connect()
    s_path = str(silver_pq)
    g_path = str(gold_pq)

    regime_sql = f"""
        SELECT
            catalyst_regime,
            COUNT(*) AS lotes,
            ROUND(AVG(duracion_total_min), 1) AS duracion_media_min,
            ROUND(AVG(conversion_pct), 2) AS conversion_media_pct,
            ROUND(AVG(viscosity_cp), 1) AS viscosidad_media_cp,
            ROUND(AVG(dq_completeness_pct), 2) AS completitud_media_pct
        FROM read_parquet('{g_path}')
        GROUP BY catalyst_regime
        ORDER BY MIN(batch_num)
    """
    bearing_sql = f"""
        SELECT
            batch_id,
            batch_num,
            ROUND(at102_mean_a, 2) AS at102_mean_a,
            ROUND(at102_p95_a, 2) AS at102_p95_a,
            ROUND(conversion_pct, 1) AS conversion_pct
        FROM read_parquet('{g_path}')
        ORDER BY batch_num
    """
    phase_sql = f"""
        SELECT
            fase_actual,
            COUNT(*) AS minutos_totales,
            ROUND(AVG("RX01:TT-101.PV"), 2) AS temp_media_c,
            ROUND(AVG("RX01:PT-101.PV"), 1) AS presion_media_kpag,
            ROUND(AVG("RX01:AT-102.PV"), 2) AS corriente_agitador_a
        FROM read_parquet('{s_path}')
        WHERE fase_actual <> 'INACTIVO'
        GROUP BY fase_actual
        ORDER BY minutos_totales DESC
    """
    golden_sql = f"""
        SELECT
            batch_id,
            duracion_total_min,
            tt101_mean_reaccion_c,
            conversion_pct,
            viscosity_cp,
            dq_completeness_pct
        FROM read_parquet('{g_path}')
        WHERE conversion_pct IS NOT NULL AND dq_completeness_pct >= 88.0
        ORDER BY conversion_pct DESC, duracion_total_min ASC
        LIMIT 5
    """

    return {
        "regime_summary": con.execute(regime_sql).fetchdf().to_dict("records"),
        "bearing_trend": con.execute(bearing_sql).fetchdf().to_dict("records"),
        "phase_summary": con.execute(phase_sql).fetchdf().to_dict("records"),
        "golden_batches": con.execute(golden_sql).fetchdf().to_dict("records"),
    }


if __name__ == "__main__":
    base = pathlib.Path("/Users/santiagozapata/pungo-academy/course-production/ingenieria-datos-industriales")
    etl = IndustrialETL()
    audit = etl.run(base / "data")
    sql_res = run_duckdb_analytics(base / "data" / "silver_rx01_1min.parquet", base / "data" / "gold_rx01_batches.parquet")
    print("Bronze DQ Score:", audit["bronze_dq_score"])
    print("Silver summary:", audit["silver_summary"])
    print("Gold summary:", audit["gold_summary"])
    print("DuckDB regime summary:", sql_res["regime_summary"])
