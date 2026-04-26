from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

SPARK_SUBMIT = (
    "/usr/local/bin/docker exec data-lakehouse-spark-master-1 "
    "/opt/spark/bin/spark-submit "
    "--packages io.delta:delta-spark_2.12:3.1.0 "
    "--master spark://spark-master:7077 "
)

with DAG(
    dag_id="lakehouse_pipeline",
    default_args=default_args,
    description="Bronze -> Silver -> Gold lakehouse pipeline",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    ingest = BashOperator(
        task_id="ingest_to_bronze",
        bash_command=f"{SPARK_SUBMIT} /opt/spark_jobs/ingest.py",
    )

    transform = BashOperator(
        task_id="transform_to_silver",
        bash_command=f"{SPARK_SUBMIT} /opt/spark_jobs/transform.py",
    )

    aggregate = BashOperator(
        task_id="aggregate_to_gold",
        bash_command=f"{SPARK_SUBMIT} /opt/spark_jobs/aggregate.py",
    )

    ingest >> transform >> aggregate