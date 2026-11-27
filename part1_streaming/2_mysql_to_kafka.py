"""Етап 3 (перша половина): MySQL -> Kafka.

Spark одноразово (batch) читає таблицю athlete_event_results з MySQL
і відправляє кожен рядок як JSON-повідомлення в топік athlete_event_results.
Так ми імітуємо джерело, яке «подає результати змагань через Kafka».
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from configs import (SPARK_PACKAGES, KAFKA_BOOTSTRAP, INPUT_TOPIC, EVENTS_TABLE,
                     jdbc_options)

spark = (SparkSession.builder
         .appName("MySQLToKafka")
         .master("local[*]")
         .config("spark.jars.packages", SPARK_PACKAGES)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Етап 3: зчитуємо результати змагань з MySQL
events_df = spark.read.format("jdbc").options(**jdbc_options(EVENTS_TABLE)).load()
total = events_df.count()
print(f"Прочитано з MySQL ({EVENTS_TABLE}): {total} рядків")

# Kafka зберігає пари ключ-значення у байтах:
#   key   - athlete_id (усі події одного атлета потрапляють в одну партицію),
#   value - увесь рядок, перетворений на JSON
kafka_df = events_df.select(
    F.col("athlete_id").cast("string").alias("key"),
    F.to_json(F.struct("*")).alias("value"),
)

# Етап 3: записуємо події в Kafka-топік (звичайний batch-запис, не стрім)
(kafka_df.write
 .format("kafka")
 .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
 .option("topic", INPUT_TOPIC)
 .save())

print(f"Відправлено в Kafka-топік '{INPUT_TOPIC}': {total} повідомлень")
print("Приклад повідомлення:")
kafka_df.select("value").show(1, truncate=False)

spark.stop()
