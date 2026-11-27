"""Етап 1: landing -> bronze.

Для кожної таблиці:
  1. завантажує CSV з FTP у landing/{table}/{table}.csv без змін (оригінальний формат);
  2. Spark читає CSV і зберігає його як parquet у bronze/{table}.

Bronze - копія джерела: усі колонки текстові, значення не змінюються.
Дві технічні правки:
  - з назви першої колонки прибираємо BOM (athlete_event_results.csv починається
    з невидимого символу \\ufeff, інакше колонка називалася б "\\ufeffedition");
  - додаємо колонку source_row - порядковий номер рядка у файлі. Вона потрібна
    в silver: з кількох версій одного виступу лишаємо першу у файлі.
"""
import os

import requests
from pyspark.sql import functions as F

from lake_config import FTP_URL, TABLES, get_spark, layer_path


def download_data(local_file_path):
    """Функція з завдання. Зміна одна: файл зберігаємо в landing/{table}/,
    а не в поточну папку (робоча папка задачі Airflow тимчасова)."""
    url = FTP_URL
    downloading_url = url + local_file_path + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url, timeout=300)

    # Перевіряємо, що запит успішний (код 200)
    if response.status_code == 200:
        landing_dir = layer_path("landing", local_file_path)
        os.makedirs(landing_dir, exist_ok=True)
        saved_path = os.path.join(landing_dir, local_file_path + ".csv")
        # Записуємо байти як є - файл у landing ідентичний файлу на FTP
        with open(saved_path, "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {saved_path}")
        return saved_path
    else:
        # Ненульовий код виходу -> spark-submit завершиться з помилкою -> задача Airflow failed
        exit(f"Failed to download the file. Status code: {response.status_code}")


def main():
    spark = get_spark("landing_to_bronze")

    for table in TABLES:
        # --- Етап 1.а): завантаження CSV з FTP у landing ---------------------------
        csv_path = download_data(table)

        # --- Етап 1.б): CSV -> DataFrame --------------------------------------------
        # header - перший рядок містить назви колонок;
        # схему НЕ виводимо (inferSchema=False): у bronze усі колонки - текст;
        # escape='"' - лапки всередині значення записані подвоєними ("").
        df = (spark.read
              .option("header", True)
              .option("quote", '"')
              .option("escape", '"')
              .csv(csv_path))

        # Прибираємо BOM з назв колонок
        df = df.toDF(*[c.replace("\ufeff", "") for c in df.columns])

        # Номер рядка у файлі. monotonically_increasing_id зростає в порядку
        # читання файлу (частини файлу читаються по порядку); значення не підряд,
        # але для визначення «що було раніше» цього достатньо.
        df = df.withColumn("source_row", F.monotonically_increasing_id())

        # --- Етап 1.в): запис у bronze/{table} у форматі parquet --------------------
        # overwrite - повторний запуск DAG перезаписує шар, а не дописує дублі
        bronze_path = layer_path("bronze", table)
        df.write.mode("overwrite").parquet(bronze_path)

        # Перевірка: читаємо записане і показуємо фінальний DataFrame
        bronze_df = spark.read.parquet(bronze_path)
        print(f"bronze/{table}: {bronze_df.count()} рядків, {len(bronze_df.columns)} колонок")
        bronze_df.show()

    spark.stop()


if __name__ == "__main__":
    main()
