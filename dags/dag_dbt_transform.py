from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"

default_args = {
    "owner":"ilham",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False
}
with DAG(
    dag_id="dbt_transform",
    default_args=default_args,
    description="dbt transform silver and gold layer",
    start_date=datetime(2026, 11, 27),
    schedule=None,
    catchup=False,
    tags = ["dbt","silver","gold"],
) as dag:

    dbt_deps = BashOperator(
        task_id = "dbt_deps",
        bash_command = f"cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir ."
    )

    dbt_seed = BashOperator(
        task_id = "dbt_seed",
        bash_command = f"cd {DBT_PROJECT_DIR} && dbt seed --full-refresh --profiles-dir ."
    )

    dbt_run = BashOperator(
        task_id = "dbt_run",
        bash_command = f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir ."
    )

    dbt_test = BashOperator(
        task_id = "dbt_test",
        bash_command = f"cd {DBT_PROJECT_DIR} && dbt test --profiles-dir ."
    )

    dbt_deps >> dbt_seed >> dbt_run >> dbt_test