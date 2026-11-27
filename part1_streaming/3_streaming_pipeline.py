"""Частина 1: End-to-End Streaming Pipeline.

MySQL athlete_bio ──(етапи 1-2: читання, очищення, перевірка)──┐
                                                               │ broadcast
Kafka athlete_event_results ──► кожен мікробатч (foreachBatch): ▼
    етап 3  JSON -> колонки, очищення, перевірка, дедуплікація
    етап 4  join з athlete_bio за athlete_id
    етап 5  середні зріст і вага по групах sport/medal/sex/country_noc + timestamp
    етап 6  запис: b) MySQL athlete_enriched_agg, a) Kafka athlete_enriched_agg
Кожна подія (прийнята чи відхилена, з причиною) пишеться в журнал processing_log.

Як забезпечено «без дублів при повторних запусках»:
  - Spark зберігає в чекпоінті, до якого офсету Kafka все оброблено -> після
    перезапуску продовжує з того ж місця;
  - подія з ключем result_id|athlete_id, який уже прийнято раніше, -> duplicate;
  - якщо батч повторюється після збою, спершу видаляємо з журналу все, що цей
    батч записав минулого разу; у таблиці результату група не оновлюється вдруге
    тим самим батчем (last_batch_id).

Правила очищення та перевірки - у quality.py, робота з MySQL - у mysql_utils.py.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

import mysql_utils
import quality
from configs import (SPARK_PACKAGES, KAFKA_BOOTSTRAP, INPUT_TOPIC, OUTPUT_TOPIC,
                     BIO_TABLE, RESULT_TABLE, LOG_TABLE, SOURCE_BIO, SOURCE_EVENTS,
                     MAX_OFFSETS_PER_TRIGGER, CHECKPOINT_DIR, jdbc_options)

spark = (SparkSession.builder
         .appName("AthleteStreamingPipeline")
         .master("local[*]")
         .config("spark.jars.packages", SPARK_PACKAGES)
         # Дані невеликі: 4 партиції після shuffle замість стандартних 200
         # (інакше кожен мікробатч запускав би сотні дрібних задач)
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Таблиці результату, журнал і VIEW batch_log (якщо їх ще немає)
mysql_utils.create_tables()


def log_rows(df, source, batch_id=None):
    """Привести df до колонок журналу processing_log.

    Очікує в df колонки: record_key, quality_reason, raw_record
    (+ kafka_partition, kafka_offset для подій).
    """
    cols = df.columns
    return df.select(
        F.lit(source).alias("source"),
        F.col("record_key").cast("string"),
        F.when(F.col("quality_reason").isNull(), "accepted")
         .otherwise("rejected").alias("status"),
        "quality_reason",
        "raw_record",
        (F.col("kafka_partition") if "kafka_partition" in cols
         else F.lit(None)).cast("int").alias("kafka_partition"),
        (F.col("kafka_offset") if "kafka_offset" in cols
         else F.lit(None)).cast("bigint").alias("kafka_offset"),
        F.lit(batch_id).cast("bigint").alias("batch_id"),
        F.current_timestamp().alias("processed_at"),
    )


def append_to_log(df):
    """Дописати рядки в журнал processing_log (Spark JDBC, режим append)."""
    df.write.format("jdbc").options(**jdbc_options(LOG_TABLE)).mode("append").save()


# =============================================================================
# Етап 1: зчитування фізичних показників атлетів з MySQL
# =============================================================================
bio_raw = spark.read.format("jdbc").options(**jdbc_options(BIO_TABLE)).load()

# =============================================================================
# Етап 2: фільтрація - очищення та перевірка даних атлетів (правила в quality.py)
# =============================================================================
# raw_record - вихідний рядок без змін (JSON), зберігаємо ДО очищення
bio_checked = quality.check_bio(bio_raw.withColumn("raw_record", F.to_json(F.struct("*"))))

# Довідник для join: лише потрібні колонки. Залишаємо й відхилених атлетів
# (з bio_reason), щоб для події розрізнити «атлета немає взагалі» і «дані атлета
# відхилено». cache - довідник читається з MySQL один раз, а не на кожному батчі.
bio_ref = (bio_checked
           .select("athlete_id", "sex", "country_noc", "height", "weight",
                   F.col("quality_reason").alias("bio_reason"))
           .cache())

# Відхилених атлетів пишемо в журнал. Довідник перевіряється при кожному старті,
# тому спершу прибираємо старі записи athlete_bio - інакше вони б дублювались.
mysql_utils.delete_log_rows(SOURCE_BIO)
bio_rejected = bio_checked.filter(F.col("quality_reason").isNotNull()) \
                          .withColumn("record_key", F.col("athlete_id"))
append_to_log(log_rows(bio_rejected, SOURCE_BIO))

# Звіт про якість довідника
print("Етап 2 - athlete_bio:")
print(f"  усього {bio_ref.count()}, коректних {bio_ref.filter('bio_reason IS NULL').count()}")
bio_ref.filter("bio_reason IS NOT NULL").groupBy("bio_reason").count() \
       .orderBy(F.desc("count")).show(truncate=False)

# =============================================================================
# Етап 3: зчитування результатів змагань з Kafka-топіку
# =============================================================================
# Схема JSON-повідомлення = колонки таблиці athlete_event_results.
# Усі поля читаємо як текст: перетворення в числа робить quality.py - так
# некоректне значення стає причиною відхилення, а не мовчазним NULL.
event_schema = StructType([StructField(name, StringType()) for name in [
    "edition", "edition_id", "country_noc", "sport", "event", "result_id",
    "athlete", "athlete_id", "pos", "medal", "isTeamSport"]])

kafka_stream = (spark.readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("subscribe", INPUT_TOPIC)
                # з початку топіку: обробляємо і події, надіслані до старту стріму
                .option("startingOffsets", "earliest")
                # обмеження розміру мікробатчу - стрім іде кількома батчами
                .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
                .load()
                # Kafka віддає value у байтах -> рядок JSON. Партицію й офсет
                # зберігаємо - це точна адреса повідомлення для журналу
                .select(F.col("value").cast("string").alias("raw_json"),
                        F.col("partition").alias("kafka_partition"),
                        F.col("offset").alias("kafka_offset")))


def process_batch(batch_df, batch_id):
    """Обробка одного мікробатчу (викликається Spark через foreachBatch)."""
    if batch_df.isEmpty():
        return

    # Повтор батчу після збою: прибираємо все, що він встиг записати минулого разу
    mysql_utils.delete_log_rows(SOURCE_EVENTS, batch_id)

    # --- Етап 3: JSON -> DataFrame, де кожне поле JSON - окрема колонка ---------------
    # from_json розбирає рядок у структуру parsed, "parsed.*" розгортає її в 11 колонок
    # (edition, edition_id, country_noc, sport, event, result_id, athlete, athlete_id,
    # pos, medal, isTeamSport). parsed лишаємо: за ним quality.py впізнає битий JSON.
    # country_noc з події -> event_country_noc: країна виступу, щоб не плутати
    # з country_noc атлета, яку беремо з athlete_bio для групування.
    events = (batch_df
              .withColumn("parsed", F.from_json("raw_json", event_schema))
              .select("raw_json", "kafka_partition", "kafka_offset", "parsed", "parsed.*")
              .withColumnRenamed("country_noc", "event_country_noc"))

    # Очищення та перевірка полів події (правила в quality.py)
    events = quality.check_events(events)

    # Порядок перевірок: правила події -> дані атлета -> дублікат.
    # Дублікат перевіряємо ОСТАННІМ: duplicate = повтор уже ПРИЙНЯТОГО виступу.
    # Так причина відхилення не залежить від того, як події розбились на батчі.

    # --- Етап 4: об'єднання з даними атлетів за athlete_id --------------------------
    # broadcast: довідник невеликий, тож Spark копіює його цілком у пам'ять кожного
    # виконавця і з'єднує на місці - без перемішування (shuffle) обох таблиць.
    # Для JDBC-таблиці Spark сам розмір не знає, тому broadcast вказуємо явно.
    # left: подія без атлета не зникає, а отримує причину відхилення.
    events = events.join(F.broadcast(bio_ref), on="athlete_id", how="left")
    events = events.withColumn("quality_reason", F.coalesce(
        F.col("quality_reason"),
        F.when(F.col("bio_reason").isNull() & F.col("height").isNull(), "athlete_not_found"),
        F.when(F.col("bio_reason").isNotNull(), "athlete_bio_rejected"),
    ))

    # --- Дедуплікація за ключем result_id|athlete_id ---------------------------------
    # Серед подій, що пройшли всі перевірки вище:
    # а) всередині батчу лишаємо першу за адресою в Kafka (партиція, офсет);
    #    події одного атлета завжди в одній партиції, тому «перша» щоразу та сама
    first_in_batch = Window.partitionBy("record_key", F.col("quality_reason").isNull()) \
                           .orderBy("kafka_partition", "kafka_offset")
    events = events.withColumn("rn", F.row_number().over(first_in_batch))

    # б) з попередніми батчами: ключі, вже прийняті раніше, беремо з журналу
    accepted_before = (spark.read.format("jdbc")
                       .options(**jdbc_options(
                           f"(SELECT DISTINCT record_key FROM {LOG_TABLE} "
                           f"WHERE source = '{SOURCE_EVENTS}' AND status = 'accepted') AS k"))
                       .load()
                       .withColumn("seen_before", F.lit(True)))
    events = events.join(accepted_before, on="record_key", how="left")

    events = events.withColumn("quality_reason", F.coalesce(
        F.col("quality_reason"),
        F.when((F.col("rn") > 1) | F.col("seen_before"), "duplicate"),
    )).withColumn("raw_record", F.col("raw_json"))

    # Події використовуються далі кілька разів (журнал, агрегація, звіт) -
    # persist, щоб Spark не рахував усе наново для кожного використання
    events.persist()

    # Кожна подія - у журнал: accepted або rejected з причиною
    append_to_log(log_rows(events, SOURCE_EVENTS, batch_id))

    # --- Етап 5: середні зріст і вага по групах + timestamp ----------------------
    # Рахуємо інкрементно: у таблиці результату зберігаються сума та кількість,
    # нове середнє = (стара сума + сума батчу) / (стара кількість + кількість батчу).
    # Так кожен батч обробляє лише нові дані, а середнє - точне по всій історії.
    batch_agg = (events.filter(F.col("quality_reason").isNull())
                 .groupBy("sport", "medal", "sex", "country_noc")
                 .agg(F.sum("height").alias("b_sum_h"),
                      F.sum("weight").alias("b_sum_w"),
                      F.count(F.lit(1)).alias("b_cnt"))
                 .withColumn("group_key", quality.group_key()))

    current = (spark.read.format("jdbc")
               .options(**jdbc_options(
                   f"(SELECT group_key, sum_height, sum_weight, events_count, last_batch_id "
                   f"FROM {RESULT_TABLE}) AS r"))
               .load())

    result = (batch_agg.join(current, on="group_key", how="left")
              # група вже оновлена цим батчем (повтор після збою) - вдруге не додаємо
              .filter(F.col("last_batch_id").isNull() | (F.col("last_batch_id") < batch_id))
              .withColumn("sum_height", F.coalesce("sum_height", F.lit(0.0)) + F.col("b_sum_h"))
              .withColumn("sum_weight", F.coalesce("sum_weight", F.lit(0.0)) + F.col("b_sum_w"))
              .withColumn("events_count", F.coalesce("events_count", F.lit(0)) + F.col("b_cnt"))
              .withColumn("avg_height", F.round(F.col("sum_height") / F.col("events_count"), 2))
              .withColumn("avg_weight", F.round(F.col("sum_weight") / F.col("events_count"), 2))
              .withColumn("timestamp", F.current_timestamp())
              .withColumn("last_batch_id", F.lit(batch_id).cast("bigint"))
              .select("group_key", "sport", "medal", "sex", "country_noc", "avg_height",
                      "avg_weight", "timestamp", "events_count", "sum_height",
                      "sum_weight", "last_batch_id"))

    # --- Етап 6.b): запис у базу даних MySQL -------------------------------------
    # upsert: нова група - вставка, наявна - оновлення; в одній транзакції.
    # Груп у батчі - тисячі рядків, тому збираємо їх на драйвер (collect).
    mysql_utils.upsert_results([tuple(r) for r in result.collect()])

    # --- Етап 6.а): запис у вихідний Kafka-топік ---------------------------------
    # Публікуємо групи, оновлені цим батчем, читаючи їх з MySQL. Так при повторі
    # батчу Kafka отримає те саме значення, навіть якщо MySQL уже оновили раніше.
    # key = хеш групи: топік у режимі compaction лишає останнє значення кожної групи.
    published = (spark.read.format("jdbc")
                 .options(**jdbc_options(
                     f"(SELECT group_key, sport, medal, sex, country_noc, avg_height, "
                     f"avg_weight, `timestamp`, events_count, last_batch_id AS batch_id "
                     f"FROM {RESULT_TABLE} WHERE last_batch_id = {batch_id}) AS p"))
                 .load())
    (published
     .select(F.col("group_key").alias("key"),
             F.to_json(F.struct("sport", "medal", "sex", "country_noc", "avg_height",
                                "avg_weight", "timestamp", "events_count",
                                "batch_id")).alias("value"))
     .write
     .format("kafka")
     .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
     .option("topic", OUTPUT_TOPIC)
     .save())

    # --- Звіт по батчу: баланс записів ----------------------------------------------
    stats = {r["quality_reason"]: r["count"]
             for r in events.groupBy("quality_reason").count().collect()}
    accepted = stats.pop(None, 0)
    print(f"Батч {batch_id}: отримано {accepted + sum(stats.values())}, "
          f"прийнято {accepted}, відхилено {sum(stats.values())} {stats or ''}; "
          f"оновлено груп {published.count()} -> MySQL + Kafka '{OUTPUT_TOPIC}'")
    published.drop("group_key").show(5, truncate=False)

    events.unpersist()


# =============================================================================
# Етап 6: стрім - кожен мікробатч обробляється функцією process_batch
# =============================================================================
query = (kafka_stream.writeStream
         .foreachBatch(process_batch)
         .option("checkpointLocation", CHECKPOINT_DIR)
         .trigger(processingTime="10 seconds")
         .start())

print(f"Стрім запущено: '{INPUT_TOPIC}' -> MySQL '{RESULT_TABLE}' + Kafka '{OUTPUT_TOPIC}'. "
      "Зупинка - Ctrl+C")
query.awaitTermination()
