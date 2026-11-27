"""Етап 4: Airflow DAG fp_batch_datalake - послідовно запускає три Spark jobs.

landing_to_bronze -> bronze_to_silver -> silver_to_gold

Кожна задача - SparkSubmitOperator: Airflow викликає spark-submit для файлу job.
conn_id spark_default задано в docker-compose.yaml (master local[*]): Spark
працює всередині контейнера Airflow. Вивід df.show() кожної job - у лозі задачі.
"""
import os
from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Spark jobs лежать поруч із цим файлом (part2_batch/, у контейнері - /opt/airflow/dags)
JOBS_DIR = os.path.dirname(os.path.abspath(__file__))

with DAG(
    dag_id="fp_batch_datalake",
    description="Batch data lake: landing -> bronze -> silver -> gold",
    start_date=datetime(2026, 11, 1),
    schedule=None,          # запуск вручну (кнопка Trigger DAG)
    catchup=False,          # не запускати пропущені інтервали з минулого
    tags=["final_project"],
) as dag:

    # Етап 1: FTP -> landing (csv) -> bronze (parquet)
    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application=os.path.join(JOBS_DIR, "landing_to_bronze.py"),
        conn_id="spark_default",
        verbose=1,
    )

    # Етап 2: bronze -> silver (clean_text, перевірки, дедуплікація) + quarantine
    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=os.path.join(JOBS_DIR, "bronze_to_silver.py"),
        conn_id="spark_default",
        verbose=1,
    )

    # Етап 3: silver -> gold (join, середні зріст і вага, timestamp)
    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=os.path.join(JOBS_DIR, "silver_to_gold.py"),
        conn_id="spark_default",
        verbose=1,
    )

    # Послідовність: кожна наступна задача стартує лише після успіху попередньої
    landing_to_bronze >> bronze_to_silver >> silver_to_gold
