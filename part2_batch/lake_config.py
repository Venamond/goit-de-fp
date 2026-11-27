"""Модуль lake_config - спільні налаштування data lake для всіх Spark jobs частини 2.

Структура папок (корінь LAKE_ROOT: /opt/airflow/data у контейнері, data/ на хості):
    landing/{table}/{table}.csv  - файл з FTP без змін
    bronze/{table}/              - parquet, копія джерела (усі колонки - текст)
    silver/{table}/              - parquet, очищені, перевірені, без дублів
    gold/avg_stats/              - parquet, середні зріст і вага по групах
    quarantine/{table}/          - parquet, відхилені рядки з причиною quality_reason
Папки створюють самі скрипти.
"""
import os

from pyspark.sql import SparkSession

# Корінь data lake: змінна оточення задана в docker-compose.yaml
LAKE_ROOT = os.getenv("LAKE_ROOT", "/opt/airflow/data")

# Звідки завантажуємо CSV
FTP_URL = "https://ftp.goit.study/neoversity/"

# Таблиці, з якими працюємо
BIO = "athlete_bio"
EVENTS = "athlete_event_results"
TABLES = [BIO, EVENTS]

# Таблиця gold-шару
GOLD_TABLE = "avg_stats"


def layer_path(layer: str, table: str) -> str:
    """Шлях до таблиці в шарі: layer_path("bronze", "athlete_bio") -> .../bronze/athlete_bio."""
    return os.path.join(LAKE_ROOT, layer, table)


def get_spark(app_name: str) -> SparkSession:
    """Створює SparkSession. Master (local[*]) передає spark-submit з conn_id spark_default."""
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    # Лише попередження та помилки: так у лозі Airflow легше знайти вивід df.show()
    spark.sparkContext.setLogLevel("WARN")
    return spark
