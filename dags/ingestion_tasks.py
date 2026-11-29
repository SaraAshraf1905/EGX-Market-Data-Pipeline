"""Tasks 1-4 of the EGX pipeline: check services, extract, consume to Mongo, Spark clean.

Same style as gold_metrics_tasks.py: call create_ingestion_tasks(dag) and chain the result.
Paths are inside the Airflow container, where the repo is mounted at /opt/airflow/project.
"""
import os
import socket

from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT = "/opt/airflow/project"
KAFKA_DIR = f"{PROJECT}/kafka-live-ingestion"


def _check_port(host, port, name):
    try:
        socket.create_connection((host, int(port)), timeout=5).close()
    except OSError as exc:
        raise RuntimeError(f"{name} is not reachable at {host}:{port} ({exc})") from exc
    print(f"OK: {name} reachable at {host}:{port}")


def check_services():
    """Fail early, with a clear message, if Kafka, MongoDB or SQL Server is down."""
    kafka_host, kafka_port = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")[0].rsplit(":", 1)
    _check_port(kafka_host, kafka_port, "Kafka")
    _check_port(os.getenv("MONGO_HOST", "host.docker.internal"), os.getenv("MONGO_PORT", "27017"), "MongoDB")
    _check_port(os.getenv("SQLSERVER_HOST", "host.docker.internal"), os.getenv("SQLSERVER_PORT", "1433"), "SQL Server")


def create_check_services_task(dag):
    return PythonOperator(task_id="check_services", python_callable=check_services, dag=dag)


def create_extract_api_prices_task(dag):
    # Producer: fetch the latest daily candles from Yahoo and publish them to Kafka (one round, then exit).
    return BashOperator(
        task_id="extract_api_prices",
        bash_command=f"cd {KAFKA_DIR} && python src/producer.py --once --ignore-market-hours",
        dag=dag,
    )


def create_consume_to_mongo_task(dag):
    # The consumer never stops by itself: stop it after 2 minutes with Ctrl+C (SIGINT).
    # timeout returns 124 when it had to stop the program, which is the expected result here.
    return BashOperator(
        task_id="consume_to_mongo",
        bash_command=(
            f"cd {KAFKA_DIR} && "
            "(timeout -s INT 120 python src/consumer.py; rc=$?; [ $rc -eq 0 ] || [ $rc -eq 124 ])"
        ),
        dag=dag,
    )


def create_spark_clean_task(dag):
    # Mongo (API + Kafka documents) -> silver parquet
    return BashOperator(
        task_id="spark_clean",
        bash_command=f"python {PROJECT}/src/transformation/transform.py",
        dag=dag,
    )


def create_ingestion_tasks(dag):
    check = create_check_services_task(dag)
    extract = create_extract_api_prices_task(dag)
    consume = create_consume_to_mongo_task(dag)
    clean = create_spark_clean_task(dag)

    check >> extract >> consume >> clean

    return check, clean
