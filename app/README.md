# Centro de Calidad de Datos y Batches — Reactor RX-01

Aplicación operativa interactiva en **Streamlit + Plotly + DuckDB** del curso **Ingeniería de Datos Industriales** (Pungo Academy · Pungo Tech).

## Ejecución local

```bash
pip install -r requirements.txt
streamlit run main.py
```

Consume la clase `IndustrialETL` (`industrial_etl.py`) y ejecuta consultas SQL directamente sobre las capas `Silver` (`silver_rx01_1min.parquet`) y `Gold` (`gold_rx01_batches.parquet`).
