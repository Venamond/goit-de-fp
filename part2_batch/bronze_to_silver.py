"""Етап 2: bronze -> silver.

Для кожної таблиці:
  1. читає bronze/{table};
  2. числові колонки (id, height, weight) -> числа через try_cast;
  3. функцію clean_text (UDF) застосовує до всіх текстових колонок;
  4. нормалізує та перевіряє значення (правила в lake_quality.py);
  5. робить дедуплікацію рядків;
  6. коректні рядки пише в silver/{table}, відхилені - у quarantine/{table}
     (вихідні значення з bronze + причина quality_reason).

Чому числа приводимо ДО clean_text: clean_text видаляє пробіли та дефіс,
тож діапазон "58-60" став би числом 5860. Після try_cast "58-60" -> NULL,
і рядок потрапляє в карантин з причиною weight_not_numeric.

athlete_bio обробляємо першою: перевірка подій використовує результат
перевірки атлетів (атлет не знайдений / відхилений).
"""
import re

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from lake_config import BIO, EVENTS, get_spark, layer_path
from lake_quality import NUMERIC_COLUMNS, check_bio, check_events, to_numbers


# --- Функція очищення тексту із завдання --------------------------------------
# Лишає лише латинські літери, цифри та символи , . \ " ' - решту видаляє
# (пробіли, дефіси, літери з діакритикою: "Art Competitions" -> "ArtCompetitions").
# Одна зміна: NULL лишається NULL. Без неї str(None) дає текст "None", і пропуск
# виглядав би як заповнене значення.
def clean_text(text):
    if text is None:
        return None
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


# Обгортаємо python-функцію в Spark UDF.
# useArrow=False - звичайна Python UDF: прискорена Arrow-версія потребує новіших pandas
# і pyarrow, ніж зафіксовані для Airflow, і Spark писав би про це попередження в лог
clean_text_udf = F.udf(clean_text, StringType(), useArrow=False)


def prepare(spark, table):
    """Кроки 1-3: читання bronze, числа через try_cast, clean_text для тексту."""
    df = spark.read.parquet(layer_path("bronze", table))

    # Вихідний рядок bronze зберігаємо структурою raw - він піде в карантин
    # без змін, щоб було видно, яке саме значення не пройшло перевірку
    df = df.withColumn("raw", F.struct(*[F.col(c) for c in df.columns]))

    # Числові колонки -> числа (try_cast: не число -> NULL, без помилки)
    df = to_numbers(df, NUMERIC_COLUMNS[table])

    # Етап 2.а): clean_text для всіх текстових колонок (числові вже не текст)
    text_cols = [name for name, dtype in df.dtypes if dtype == "string"]
    for col_name in text_cols:
        df = df.withColumn(col_name, clean_text_udf(df[col_name]))
        # якщо після очищення нічого не лишилось (" " -> "") - це пропуск
        df = df.withColumn(col_name, F.when(F.col(col_name) == "", None)
                                      .otherwise(F.col(col_name)))
    return df


def save(df, table):
    """Крок 6: коректні рядки -> silver, відхилені -> quarantine."""
    # persist: df використовується кілька разів (два записи і звіт) -
    # без нього Spark щоразу рахував би все наново, включно з UDF
    df.persist()

    silver = (df.filter(F.col("quality_reason").isNull())
                .drop("quality_reason", "raw", "source_row"))
    quarantine = (df.filter(F.col("quality_reason").isNotNull())
                    .select("raw.*", "quality_reason"))

    silver.write.mode("overwrite").parquet(layer_path("silver", table))
    quarantine.write.mode("overwrite").parquet(layer_path("quarantine", table))

    # Звіт: скільки рядків прийнято і з яких причин відхилено
    print(f"silver/{table}: прийнято {silver.count()} з {df.count()} рядків")
    print(f"quarantine/{table}: причини відхилення")
    quarantine.groupBy("quality_reason").count().orderBy(F.desc("count")).show(truncate=False)


def main():
    spark = get_spark("bronze_to_silver")

    # --- athlete_bio ---------------------------------------------------------------
    # Етап 2.б): дедуплікація - всередині check_bio (правила duplicate_row
    # і duplicate_athlete_id)
    bio = check_bio(prepare(spark, BIO))
    save(bio, BIO)

    # Статус атлета для перевірки подій: 1 - прийнятий, 0 - відхилений.
    # max по athlete_id: атлет прийнятий, якщо прийнято хоча б один його рядок.
    # Так точна копія рядка (duplicate_row) не робить відхиленим самого атлета:
    # перша копія прийнята. Різні версії (duplicate_athlete_id) відхилено всі -> 0.
    bio_status = (bio.filter(F.col("athlete_id").isNotNull())
                     .groupBy("athlete_id")
                     .agg(F.max(F.col("quality_reason").isNull().cast("int")).alias("bio_ok")))

    # --- athlete_event_results -----------------------------------------------------
    # Етап 2.б): дедуплікація - всередині check_events (правило duplicate)
    events = check_events(prepare(spark, EVENTS), bio_status)
    save(events, EVENTS)

    # Фінальні DataFrame silver-шару
    print(f"silver/{BIO}:")
    spark.read.parquet(layer_path("silver", BIO)).show()
    print(f"silver/{EVENTS}:")
    spark.read.parquet(layer_path("silver", EVENTS)).show()

    spark.stop()


if __name__ == "__main__":
    main()
