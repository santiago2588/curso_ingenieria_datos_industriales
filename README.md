# Ingeniería de Datos Industriales — Pungo Academy

Repositorio oficial del curso **Ingeniería de Datos Industriales** de **Pungo Academy** (`academy.pungoapp.com`), impartido por **Santiago Zapata, PhD**.

## ¿Qué construirás en este curso?
Un pipeline **Medallion (Bronze → Silver → Gold)** reproducible en **Python, Parquet y DuckDB** aplicado a dos casos reales:
1. **Reactor Batch RX-01:** integración de 6 fuentes OT/IT (`PI Historian`, `OPC-UA`, `Batch Events`, `LIMS`, `DCS Config`, `Tag Dictionary`) con contratos declarativos, detección de 8 rachas congeladas, conversión `°F → °C`, corrección de desfase UTC (`-5h` validado con correlación cruzada de `r = -0.50` a `r = 0.9999`), `merge_asof` sin *data leakage* y detección de deriva en rodamientos (`+7.0 A`).
2. **Proyecto Capstone (Módulo 6) — Caldera Industrial Real:** normalización de `34,560` lecturas reales cada 5 segundos hacia capas Silver 1-min y Gold 1-hora en Parquet + KPIs SQL con DuckDB.

## Notebooks en Google Colab

| # | Notebook | Abrir en Colab |
|---|---|---|
| `00` | Configuración del Entorno y Datasets | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/00_configuracion_entorno.ipynb) |
| `01` | Exploración de Datos Industriales OT/IT | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/01_exploracion_datos_industriales.ipynb) |
| `02` | Limpieza y Auditoría de Calidad OT | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/02_limpieza_calidad_datos.ipynb) |
| `03` | Alineación Temporal y Zonas Horarias | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/03_alineacion_temporal.ipynb) |
| `04` | Pipeline ETL Medallion y DuckDB | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/04_pipeline_etl_completo.ipynb) |
| `05` | Dashboards de Calidad y Batch Overlay | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/05_dashboard_calidad.ipynb) |
| `06` | Caso de Estudio: ETL de Caldera Real (5s → Gold) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/santiago2588/curso_ingenieria_datos_industriales/blob/main/notebooks/06_caso_estudio_caldera_etl.ipynb) |

## Ejecutar la App Operativa en Streamlit

```bash
cd app
pip install -r requirements.txt
streamlit run main.py
```

---
www.pungoapp.com | contacto@pungoapp.com | Pungo Tech · Quito, Ecuador
