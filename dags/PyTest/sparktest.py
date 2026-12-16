from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from datetime import datetime
from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

SPARK_CONTAINER = "spark-master"          # your master container's name
MASTER_URL = "spark://spark-master:7077"  # as shown at the top of the Spark UI

with DAG(
    dag_id="spark_pi_ssh",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # manual trigger for now
    catchup=False,
    tags=["spark", "test"],
) as dag:

    run_pi = SSHOperator(
        task_id="run_pi",
        ssh_conn_id="spark_host",
        command=(
            f"docker exec {SPARK_CONTAINER} /opt/spark/bin/spark-submit "
            f"--master {MASTER_URL} "
            "--conf spark.jars.ivy=/tmp/ivy "
            "/opt/spark/examples/src/main/python/pi.py 50"
        ),
        cmd_timeout=600,
    )