"""Task 9: build the dashboard data files that Power BI reads."""
from airflow.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"


def create_prepare_dashboard_data_task(dag):
    # Reads the metric CSVs from exports/ and writes fact_prices, fact_monthly, dim_symbols, dim_date,
    # coverage_summary and excluded_symbols into exports/dashboard/
    return BashOperator(
        task_id="prepare_dashboard_data",
        bash_command=f"python {PROJECT}/src/export/prepare_dashboard_data.py",
        dag=dag,
    )
