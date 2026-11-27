"""Модуль configs - спільні налаштування частини 1.

Що тут є:
  - адреси MySQL і Kafka та облікові дані (читаються з файлу .env у корені проєкту;
    у коді паролів немає, шаблон без секретів - .env.example);
  - імена таблиць і топіків;
  - налаштування Spark (додаткові пакети, папка чекпоінту).

Усі інші модулі частини 1 беруть налаштування лише звідси.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

# Корінь проєкту = папка на рівень вище за part1_streaming/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# --- MySQL -------------------------------------------------------------------
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DB = os.getenv("MYSQL_DATABASE", "olympic_dataset")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"

# Вхідні таблиці (завантажені з CSV при першому старті MySQL)
BIO_TABLE = "athlete_bio"                    # фізичні дані атлетів (етап 1)
EVENTS_TABLE = "athlete_event_results"       # результати змагань (етап 3)

# Таблиці, які створює стрім
RESULT_TABLE = "athlete_enriched_agg"        # результат: 1 рядок на групу (етап 6.b)
LOG_TABLE = "processing_log"                 # журнал: прийняті та відхилені записи
BATCH_LOG_VIEW = "batch_log"                 # VIEW: баланс записів по батчах

# Значення колонки processing_log.source - звідки прийшов запис
SOURCE_BIO = "athlete_bio"
SOURCE_EVENTS = "kafka:athlete_event_results"

# --- Kafka -------------------------------------------------------------------
# Локальний брокер без автентифікації, тому префікси й паролі не потрібні
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
INPUT_TOPIC = "athlete_event_results"        # події змагань (етап 3)
OUTPUT_TOPIC = "athlete_enriched_agg"        # результат стріму (етап 6.a)

# --- Spark -------------------------------------------------------------------
# Spark працює в JVM: Java 21, встановлена через brew
os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@21")

# Додаткові модулі Spark, які він сам завантажить з Maven при першому запуску:
#   - конектор Kafka для Spark 4.x (Scala 2.13)
#   - JDBC-драйвер MySQL (той самий mysql-connector-j 8.0.32, що й у завданні)
SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0",
    "com.mysql:mysql-connector-j:8.0.32",
])

# Скільки повідомлень Kafka брати в один мікробатч
MAX_OFFSETS_PER_TRIGGER = 50000

# Чекпоінт стріму: тут Spark зберігає, до якого офсету Kafka вже все оброблено,
# щоб після перезапуску продовжити з того ж місця, а не читати топік спочатку
CHECKPOINT_DIR = str(PROJECT_ROOT / "checkpoints" / "part1_pipeline")


def jdbc_options(table):
    """Параметри для spark.read/write.format('jdbc').

    table - ім'я таблиці або підзапит у дужках з аліасом, наприклад
    "(SELECT ... FROM t) AS q" - тоді MySQL поверне лише потрібні рядки.
    """
    return {
        "url": JDBC_URL,
        "driver": "com.mysql.cj.jdbc.Driver",
        "dbtable": table,
        "user": MYSQL_USER,
        "password": MYSQL_PASSWORD,
    }
