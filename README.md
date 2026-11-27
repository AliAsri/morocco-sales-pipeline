# Automated sales ETL — Python, Parquet, GitHub Actions, Power BI

A small, automated ETL pipeline: it reads a sales export, cleans and selects the useful columns, writes a compact
Parquet file for Power BI, and runs every day on GitHub Actions without any server to maintain.

## How it works

```
data/Orders.csv ──► run_etl.py ──► output/sales_report.parquet ──► Power BI report
                      (pandas)           (GitHub Actions artifact)
```

1. **Extract** — `run_etl.py` reads `data/Orders.csv` (9,800 order lines, 4,922 distinct orders).
2. **Transform** — parses order and ship dates (day-first format) and keeps the analysis columns:
   Order ID, Order Date, Category, Sub-Category, Sales.
3. **Load** — writes `output/sales_report.parquet` with pandas and PyArrow.
4. **Schedule** — `.github/workflows/etl-workflow.yml` runs the pipeline every day at 06:00 UTC (and on demand),
   then publishes the Parquet file as a downloadable artifact.

The source CSV is about 2.1 MB; the Parquet output is about 133 KB. Most of that reduction comes from keeping only
5 columns, the rest from Parquet's columnar compression.

## Run locally

```powershell
pip install pandas pyarrow
python run_etl.py
```

## Airflow prototype

`dags/sales_ingestion_dag.py` and `docker-compose.yml` contain a first orchestration test with Apache Airflow in
Docker: a manually triggered DAG that reads and previews the source file. I chose GitHub Actions for the final
scheduling because it needs no permanent Airflow server.

## Limits and next steps

- No schema validation or rejected-rows handling yet: a malformed date stops the run.
- No automated tests yet.
- Next steps: data validation (pandera or Great Expectations), a unit test in the workflow, and loading the Parquet
  file to cloud storage for Power BI.

## Stack

Python · pandas · PyArrow · Parquet · GitHub Actions · Apache Airflow (prototype) · Docker · Power BI

## Author

Mohamed-Ali ASRI — [LinkedIn](https://linkedin.com/in/mohamed-ali-asri) · [GitHub](https://github.com/AliAsri)
