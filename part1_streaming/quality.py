"""Модуль quality - правила очищення та перевірки якості даних.

Алгоритм для кожного набору даних однаковий:
  1. Нормалізація - приводимо значення до єдиного вигляду, нічого не відкидаючи
     (обрізаємо пробіли, вирівнюємо регістр, текст -> число).
  2. Валідація - кожен рядок отримує колонку quality_reason: назву ПЕРШОГО
     порушеного правила або NULL, якщо рядок коректний.
  3. Далі pipeline ділить дані: quality_reason IS NULL -> у розрахунок,
     інакше -> у журнал processing_log зі статусом rejected.

Межі допустимих значень винесені в константи нижче - їх легко змінити.
Межі взято з фізіології людини, а НЕ підігнано під поточні дані
(зараз у даних зріст 127-226 см і вага 25-198 кг - усе в межах).
"""
from pyspark.sql import Column, Window
from pyspark.sql import functions as F

# --- Межі та довідники ---------------------------------------------------------
HEIGHT_MIN, HEIGHT_MAX = 100, 250      # см; найвища людина в історії - 272 см
WEIGHT_MIN, WEIGHT_MAX = 20, 250       # кг; запас для гімнастів і важкоатлетів
ALLOWED_SEX = ["Male", "Female"]
ALLOWED_MEDALS = ["Gold", "Silver", "Bronze", "No medal"]
NO_MEDAL = "No medal"

# Пробільні символи, включно з нерозривним пробілом (\u00A0): у джерелі
# трапляється вага "56\u00A0"
_SPACES = r"[\s\u00A0]"


# --- Нормалізація ---------------------------------------------------------------
def clean_str(col_name: str) -> Column:
    """Обрізає пробіли по краях, кілька пробілів поспіль -> один, порожнє -> NULL."""
    trimmed = F.regexp_replace(F.col(col_name), rf"^{_SPACES}+|{_SPACES}+$", "")
    single = F.regexp_replace(trimmed, rf"{_SPACES}+", " ")
    return F.when(single == "", None).otherwise(single)


def to_number(col_name: str) -> Column:
    """Текст -> число (double). Якщо значення не є одним числом - NULL.

    - "77,5" (десяткова кома) -> 77.5;
    - "58-60" (діапазон), "66, 67" (список) -> NULL: однозначного числа немає.
    try_cast повертає NULL замість помилки; звичайний cast у Spark 4 (режим ANSI)
    зупинив би всю програму. Регулярку «прибрати все, крім цифр» не використовуємо:
    "58-60" перетворилося б на 5860.
    """
    v = clean_str(col_name)
    v = F.when(v.rlike(r"^\d+,\d{1,2}$"), F.regexp_replace(v, ",", ".")).otherwise(v)
    return v.try_cast("double")


def to_int(col_name: str) -> Column:
    """Текст/число -> ціле (bigint) в єдиному форматі: "00123" і "123" -> 123."""
    return clean_str(col_name).try_cast("bigint")


def normalize_medal(col_name: str) -> Column:
    """NULL, "", рядок з пробілів, "no medal" у будь-якому регістрі -> "No medal".

    Інші значення -> формат "Gold" (перша літера велика). Чи є отримане значення
    у списку дозволених, перевіряє вже валідація (invalid_medal).
    """
    v = clean_str(col_name)
    return (F.when(v.isNull() | (F.lower(v) == "no medal"), F.lit(NO_MEDAL))
             .otherwise(F.initcap(v)))


# --- Нормалізація + валідація наборів даних ------------------------------------------
def check_bio(df):
    """athlete_bio: повертає df з очищеними колонками та quality_reason.

    Перевіряємо лише поля, що впливають на результат:
    athlete_id, sex, country_noc, height, weight.
    """
    raw_h, raw_w = clean_str("height"), clean_str("weight")
    out = (df
           .withColumn("athlete_id", to_int("athlete_id"))
           # скільки разів трапляється цей athlete_id у довіднику (має бути 1)
           .withColumn("id_count", F.count(F.lit(1)).over(Window.partitionBy("athlete_id")))
           .withColumn("sex", F.initcap(clean_str("sex")))
           .withColumn("country_noc", F.upper(clean_str("country_noc")))
           .withColumn("height_raw_clean", raw_h)        # потрібні, щоб відрізнити
           .withColumn("weight_raw_clean", raw_w)        # «порожньо» від «не число»
           .withColumn("height", to_number("height"))
           .withColumn("weight", to_number("weight")))

    # when(...).when(...) - перше правило, що спрацювало, стає причиною
    reason = (
        F.when(F.col("athlete_id").isNull(), "missing_athlete_id")
         .when(F.col("athlete_id") <= 0, "invalid_athlete_id")
         # дубль ключа: не знаємо, яка версія правильна, тому відкидаємо всі -
         # інакше join розмножив би події цього атлета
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
               .drop("height_raw_clean", "weight_raw_clean", "id_count"))


def check_events(df):
    """Події з Kafka -> очищені колонки + record_key + quality_reason.

    Очікує в df: raw_json (рядок повідомлення), parsed (результат from_json)
    і поля JSON окремими текстовими колонками (result_id, athlete_id, sport, medal, ...).

    record_key = "result_id|athlete_id" - ключ виступу (один атлет в одному
    змаганні). Обидва поля - цілі числа, тому склейка через "|" однозначна.
    """
    out = (df
           .withColumn("result_id", to_int("result_id"))
           .withColumn("athlete_id", to_int("athlete_id"))
           .withColumn("sport", clean_str("sport"))
           .withColumn("medal", normalize_medal("medal"))
           # ключ лише коли є обидві частини (concat_ws мовчки пропустив би NULL)
           .withColumn("record_key",
                       F.when(F.col("result_id").isNotNull() & F.col("athlete_id").isNotNull(),
                              F.concat_ws("|", "result_id", "athlete_id"))))

    reason = (
        # get_json_object(..., "$") повертає NULL, якщо рядок - не валідний JSON
        # (from_json у такому разі може дати не NULL, а структуру з порожніх полів)
        F.when(F.col("parsed").isNull() | F.get_json_object("raw_json", "$").isNull(),
               "broken_json")
         .when(F.col("result_id").isNull(), "missing_result_id")
         .when(F.col("athlete_id").isNull(), "missing_athlete_id")
         .when((F.col("result_id") <= 0) | (F.col("athlete_id") <= 0), "invalid_id")
         .when(F.col("sport").isNull(), "missing_sport")
         .when(~F.col("medal").isin(ALLOWED_MEDALS), "invalid_medal")
    )
    return out.withColumn("quality_reason", reason)


def group_key() -> Column:
    """Ключ групи = SHA-256 від нормалізованих полів групи.

    lower() - додаткова страховка від різниці в регістрі; "|" - роздільник.
    Цей ключ - первинний ключ таблиці результату і key повідомлення в Kafka.
    """
    return F.sha2(F.lower(F.concat_ws("|", "sport", "medal", "sex", "country_noc")), 256)
