from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG("spark_test", start_date=datetime(2026, 12, 1),
         schedule=None, catchup=False) as dag:

    run = SparkSubmitOperator(
        task_id="run_pi_test",
        conn_id="spark_default",
        application="/opt/airflow/jobs/pi_test.py",
        conf={
            "spark.driver.host": "<airflow-worker-container-name>",
            "spark.driver.bindAddress": "0.0.0.0",
        },
        verbose=True,
    )