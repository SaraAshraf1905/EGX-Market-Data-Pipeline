"""Main DAG: tasks 1-4 (ingestion + Spark clean), 5-8 (gold, dbt, CSV export) and 9 (dashboard data).

Trigger by hand in the Airflow web page (schedule=None).
"""
from datetime import datetime, timedelta

from airflow import DAG
from dashboard_tasks import create_prepare_dashboard_data_task
from gold_metrics_tasks import create_gold_metrics_tasks
from ingestion_tasks import create_ingestion_tasks

with DAG(
    dag_id="daily_egx_ingest_and_metrics",
    description="EGX pipeline: Yahoo -> Kafka -> Mongo -> Spark -> SQL Server gold -> dbt metrics -> CSV for Power BI",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "egx-team", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["egx"],
) as dag:

    first, spark_clean = create_ingestion_tasks(dag)   # tasks 1-4
    merge, export = create_gold_metrics_tasks(dag)     # tasks 5-8

    prepare = create_prepare_dashboard_data_task(dag)  # task 9

    spark_clean >> merge
    export >> prepare
