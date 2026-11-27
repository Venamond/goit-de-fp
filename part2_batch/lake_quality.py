"""Модуль lake_quality - правила очищення та перевірки якості для silver-шару.

Ті самі правила й межі, що в частині 1 (part1_streaming/quality.py). Код продубльовано,
бо контейнер Airflow бачить лише папку part2_batch/ (у контейнері - /opt/airflow/dags).

Алгоритм для кожної таблиці:
  1. Нормалізація - приводимо значення до єдиного вигляду, нічого не відкидаючи
     (текст -> число, регістр, "No medal").
  2. Валідація - кожен рядок отримує колонку quality_reason: назву ПЕРШОГО
     порушеного правила або NULL, якщо рядок коректний.
  3. bronze_to_silver.py ділить дані: quality_reason IS NULL -> silver,
     інакше -> quarantine.
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# --- Межі та довідники ---------------------------------------------------------
HEIGHT_MIN, HEIGHT_MAX = 100, 250      # см; найвища людина в історії - 272 см
WEIGHT_MIN, WEIGHT_MAX = 20, 250       # кг; запас для гімнастів і важкоатлетів
ALLOWED_SEX = ["Male", "Female"]
ALLOWED_MEDALS = ["Gold", "Silver", "Bronze", "No medal"]
NO_MEDAL = "No medal"

# Числові колонки кожної таблиці та їх тип. Решта колонок - текстові.
NUMERIC_COLUMNS = {
    "athlete_bio": {"athlete_id": "bigint", "height": "double", "weight": "double"},
    "athlete_event_results": {"edition_id": "bigint", "result_id": "bigint",
                              "athlete_id": "bigint"},
}

# Пробільні символи, включно з нерозривним пробілом (\u00A0): у джерелі
# трапляється вага "56\u00A0"
_SPACES = r"[\s\u00A0]"


# --- Нормалізація ---------------------------------------------------------------
def clean_str(col: Column) -> Column:
    """Обрізає пробіли по краях, кілька пробілів поспіль -> один, порожнє -> NULL."""
    trimmed = F.regexp_replace(col, rf"^{_SPACES}+|{_SPACES}+$", "")
    single = F.regexp_replace(trimmed, rf"{_SPACES}+", " ")
    return F.when(single == "", None).otherwise(single)


def to_numbers(df: DataFrame, columns: dict) -> DataFrame:
    """Текст -> число для колонок {назва: тип}. Якщо значення не є одним числом - NULL.

    - "77,5" (десяткова кома) -> 77.5;
    - "58-60" (діапазон), "66, 67" (список) -> NULL: однозначного числа немає.
    try_cast повертає NULL замість помилки; звичайний cast у Spark 4 (режим ANSI)
    зупинив би всю програму. Регулярку «прибрати все, крім цифр»
    не використовуємо: "58-60" перетворилося б на 5860.
    """
    for name, type_name in columns.items():
        v = clean_str(F.col(name))
        v = F.when(v.rlike(r"^\d+,\d{1,2}$"), F.regexp_replace(v, ",", ".")).otherwise(v)
        df = df.withColumn(name, v.try_cast(type_name))
    return df


def normalize_medal(col: Column) -> Column:
    """NULL або "nomedal"/"no medal" у будь-якому регістрі -> "No medal".

    clean_text прибирає пробіли, тому "No medal" після неї стає "Nomedal" -
    повертаємо канонічне значення. Інші значення -> формат "Gold".
    Чи є значення серед дозволених, перевіряє валідація (invalid_medal).
    """
    return (F.when(col.isNull() | F.lower(col).isin("nomedal", "no medal"), F.lit(NO_MEDAL))
             .otherwise(F.initcap(col)))


# --- Нормалізація + валідація таблиць -------------------------------------------------
def check_bio(df: DataFrame) -> DataFrame:
    """athlete_bio: повертає df з нормалізованими колонками та quality_reason.

    Очікує: числові колонки вже приведені (to_numbers), текстові - очищені clean_text,
    колонка raw - структура з вихідними значеннями bronze, source_row - номер рядка.
    Перевіряємо лише поля, що впливають на результат:
    athlete_id, sex, country_noc, height, weight.
    """
    raw_cols = [F.col(f"raw.{c}") for c in df.select("raw.*").columns if c != "source_row"]
    out = (df
           .withColumn("sex", F.initcap(F.col("sex")))
           .withColumn("country_noc", F.upper(F.col("country_noc")))
           # повна копія рядка: номер копії серед однакових рядків (1 - перша у файлі)
           .withColumn("copy_no", F.row_number().over(
               Window.partitionBy(*raw_cols).orderBy("source_row")))
           # скільки РІЗНИХ рядків має цей athlete_id (має бути 1);
           # повні копії не рахуємо - вони відкидаються окремо як duplicate_row
           .withColumn("id_count", F.sum(F.when(F.col("copy_no") == 1, 1).otherwise(0))
                       .over(Window.partitionBy("athlete_id")))
           # вихідний текст без пробілів по краях: щоб відрізнити «порожньо» від «не число»
           .withColumn("height_raw_clean", clean_str(F.col("raw.height")))
           .withColumn("weight_raw_clean", clean_str(F.col("raw.weight"))))

    # when(...).when(...) - перше правило, що спрацювало, стає причиною
    reason = (
        F.when(F.col("athlete_id").isNull(), "missing_athlete_id")
         .when(F.col("athlete_id") <= 0, "invalid_athlete_id")
         # точна копія вже наявного рядка - лишаємо першу, решту відкидаємо
         .when(F.col("copy_no") > 1, "duplicate_row")
         # різні рядки з одним athlete_id: не знаємо, яка версія правильна, тому
         # відкидаємо всі - інакше join розмножив би виступи цього атлета
         .when(F.col("id_count") > 1, "duplicate_athlete_id")
         .when(F.col("height_raw_clean").isNull(), "height_missing")
         .when(F.col("height").isNull(), "height_not_numeric")
         .when(~F.col("height").between(HEIGHT_MIN, HEIGHT_MAX), "height_out_of_range")
         .when(F.col("weight_raw_clean").isNull(), "weight_missing")
         .when(F.col("weight").isNull(), "weight_not_numeric")
         .when(~F.col("weight").between(WEIGHT_MIN, WEIGHT_MAX), "weight_out_of_range")
         .when(F.col("sex").isNull(), "sex_missing")
         .when(~F.col("sex").isin(ALLOWED_SEX), "invalid_sex")
         .when(F.col("country_noc").isNull(), "country_noc_missing")
         .when(~F.col("country_noc").rlike("^[A-Z]{3}$"), "invalid_country_noc")
    )
    return (out.withColumn("quality_reason", reason)
               .drop("height_raw_clean", "weight_raw_clean", "copy_no", "id_count"))


def check_events(df: DataFrame, bio_status: DataFrame) -> DataFrame:
    """athlete_event_results: нормалізація + quality_reason.

    Порядок перевірок той самий, що в частині 1:
      1) правила самої події;
      2) дані атлета (чи є атлет у athlete_bio і чи пройшов він перевірку);
      3) дублікат - повтор уже ПРИЙНЯТОГО виступу.
    bio_status: athlete_id + bio_ok (1 - атлет прийнятий, 0 - відхилений).
    record_key = "result_id|athlete_id" - ключ виступу (один атлет в одному змаганні).
    """
    out = (df
           .withColumn("medal", normalize_medal(F.col("medal")))
           # ключ лише коли є обидві частини (concat_ws мовчки пропустив би NULL)
           .withColumn("record_key",
                       F.when(F.col("result_id").isNotNull() & F.col("athlete_id").isNotNull(),
                              F.concat_ws("|", "result_id", "athlete_id"))))

    # 1) правила події
    reason = (
        F.when(F.col("result_id").isNull(), "missing_result_id")
         .when(F.col("athlete_id").isNull(), "missing_athlete_id")
         .when((F.col("result_id") <= 0) | (F.col("athlete_id") <= 0), "invalid_id")
         .when(F.col("sport").isNull(), "missing_sport")
         .when(~F.col("medal").isin(ALLOWED_MEDALS), "invalid_medal")
    )
    out = out.withColumn("quality_reason", reason)

    # 2) дані атлета. left join: подія без атлета не зникає, а отримує причину.
    # broadcast: довідник атлетів невеликий, Spark копіює його цілком на кожен
    # виконавець і з'єднує без перемішування (shuffle) великої таблиці подій.
    out = out.join(F.broadcast(bio_status), on="athlete_id", how="left")
    out = out.withColumn("quality_reason", F.coalesce(
        F.col("quality_reason"),
        F.when(F.col("bio_ok").isNull(), "athlete_not_found"),
        F.when(F.col("bio_ok") == 0, "athlete_bio_rejected"),
    ))

    # 3) дублікат: серед подій, що пройшли всі перевірки вище, для кожного
    # record_key лишаємо першу у файлі (найменший source_row), решта - duplicate.
    # Повні копії рядків - окремий випадок цього правила (той самий ключ).
    first = Window.partitionBy("record_key", F.col("quality_reason").isNull()) \
                  .orderBy("source_row")
    out = out.withColumn("rn", F.row_number().over(first))
    out = out.withColumn("quality_reason", F.coalesce(
        F.col("quality_reason"),
        F.when(F.col("rn") > 1, "duplicate"),
    ))
    return out.drop("bio_ok", "rn", "record_key")
