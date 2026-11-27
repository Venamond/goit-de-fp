"""Етап 3: silver -> gold.

  1. читає silver/athlete_bio і silver/athlete_event_results;
  2. join за athlete_id;
  3. для кожної комбінації sport, medal, sex, country_noc - середні weight і height;
  4. додає колонку timestamp - час виконання програми;
  5. пише результат у gold/avg_stats.

Очищення тут немає: дані в silver уже перевірені, weight і height - числа (double).
Середнє рахується по виступах (рядках після join): атлет з кількома виступами
в одній групі входить у середнє стільки разів, скільки має виступів.
"""
from pyspark.sql import functions as F

from lake_config import BIO, EVENTS, GOLD_TABLE, get_spark, layer_path


def main():
    spark = get_spark("silver_to_gold")

    # --- Етап 3.а): читання silver -------------------------------------------------
    # sex і country_noc беремо з athlete_bio (дані атлета). country_noc є і в
    # подіях (країна виступу) - прибираємо її, щоб після join не було двох колонок
    bio = (spark.read.parquet(layer_path("silver", BIO))
           .select("athlete_id", "sex", "country_noc", "height", "weight"))
    events = (spark.read.parquet(layer_path("silver", EVENTS))
              .select("athlete_id", "sport", "medal"))

    # --- Етап 3.б): join за athlete_id ---------------------------------------------
    # inner: у середні йдуть лише виступи, для яких є дані атлета. У silver усі
    # події вже мають прийнятого атлета, тому join нічого не відкидає (перевірка нижче).
    joined = events.join(bio, on="athlete_id", how="inner")
    lost = events.join(bio, on="athlete_id", how="left_anti").count()
    print(f"подій без атлета (не потрапили в join): {lost}")

    # --- Етап 3.в): середні зріст і вага по групах + timestamp ---------------------
    gold = (joined
            .groupBy("sport", "medal", "sex", "country_noc")
            .agg(F.avg("weight").alias("avg_weight"),
                 F.avg("height").alias("avg_height"))
            .withColumn("timestamp", F.current_timestamp()))

    # --- Етап 3.г): запис у gold/avg_stats -----------------------------------------
    gold_path = layer_path("gold", GOLD_TABLE)
    gold.write.mode("overwrite").parquet(gold_path)

    # Фінальний DataFrame gold-шару; truncate=False - щоб timestamp було видно повністю
    result = spark.read.parquet(gold_path)
    print(f"gold/{GOLD_TABLE}: {result.count()} груп")
    result.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
