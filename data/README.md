# Datasets y Capas Medallion — Ingeniería de Datos Industriales

Para mantener el repositorio ágil y reproducible desde Google Colab o entorno local, los datasets completos se descargan directamente desde el CDN oficial de Pungo Academy:

## Datasets Crudos (Capa Bronze — RX-01 Reactor Batch)
- `historian_compressed.csv` (19,161 × 4, PI Historian comprimido): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/historian_compressed.csv`
- `opcua_export.csv` (6,495 × 28, Gateway OPC-UA con salto UTC y `StatusCode`): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/opcua_export.csv`
- `batch_events.csv` (724 × 7, 43 lotes `LOTE-001`..`LOTE-043`): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/batch_events.csv`
- `lims_lab_results.csv` (89 × 14, laboratorio asíncrono): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/lims_lab_results.csv`
- `dcs_tag_config.csv` (20 × 13, contrato declarativo DCS): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/dcs_tag_config.csv`
- `tag_dictionary.csv` (18 × 8, diccionario de tags): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/tag_dictionary.csv`

## Telemetría Capstone (Módulo 6 — Caldera Industrial Real)
- `boiler_dcs_5s_raw.csv` (34,560 × 31, cada 5 segundos / 48 h): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/boiler_dcs_5s_raw.csv`
- `boiler_tag_dictionary.csv` (30 × 3, diccionario de sensores caldera): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/boiler_tag_dictionary.csv`

## Artefactos Medallion Preconstruidos (Silver / Gold Parquet + Audit)
- `silver_rx01_1min.parquet` (24,332 × 27): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/silver_rx01_1min.parquet`
- `gold_rx01_batches.parquet` (43 lotes): `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/gold_rx01_batches.parquet`
- `quality_audit.json`: `https://d29ikw7e1z6k4e.cloudfront.net/curso_data_eng/quality_audit.json`
