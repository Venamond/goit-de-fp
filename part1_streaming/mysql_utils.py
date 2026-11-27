"""Модуль mysql_utils - робота з MySQL напряму (через pymysql), де Spark JDBC не вистачає.

Spark уміє JDBC лише «прочитати таблицю» і «дописати/перезаписати таблицю».
Тут - те, чого він не вміє:
  - створити таблиці з потрібними типами, ключами та коментарями до колонок;
  - видалити рядки конкретного батчу (захист від дублів при повторі батчу);
  - upsert: вставити рядок або оновити наявний з тим самим ключем;
  - повністю прибрати вихідні таблиці (скидання перед чистим запуском).
"""
import pymysql

from configs import (MYSQL_HOST, MYSQL_PORT, MYSQL_DB, MYSQL_USER, MYSQL_PASSWORD,
                     RESULT_TABLE, LOG_TABLE, BATCH_LOG_VIEW, SOURCE_EVENTS)

# --- DDL: таблиці, які створює стрім ---------------------------------------------------
CREATE_RESULT_TABLE = f"""
CREATE TABLE IF NOT EXISTS {RESULT_TABLE} (
    group_key     CHAR(64)     NOT NULL COMMENT 'SHA-256 від sport|medal|sex|country_noc (нижній регістр) - ключ групи; також key повідомлення в Kafka',
    sport         VARCHAR(128) NOT NULL COMMENT 'Вид спорту (з події)',
    medal         VARCHAR(16)  NOT NULL COMMENT 'Gold / Silver / Bronze / No medal (відсутність медалі)',
    sex           VARCHAR(16)  NOT NULL COMMENT 'Стать атлета (з athlete_bio)',
    country_noc   CHAR(3)      NOT NULL COMMENT 'Країна атлета, код NOC (з athlete_bio)',
    avg_height    DOUBLE       NOT NULL COMMENT 'Середній зріст, см = sum_height / events_count',
    avg_weight    DOUBLE       NOT NULL COMMENT 'Середня вага, кг = sum_weight / events_count',
    `timestamp`   DATETIME(3)  NOT NULL COMMENT 'Коли середні були пораховані (останнє оновлення групи)',
    events_count  BIGINT       NOT NULL COMMENT 'Скільки виступів (подій) враховано в середніх',
    sum_height    DOUBLE       NOT NULL COMMENT 'Накопичена сума зросту - для інкрементного перерахунку середнього',
    sum_weight    DOUBLE       NOT NULL COMMENT 'Накопичена сума ваги - для інкрементного перерахунку середнього',
    last_batch_id BIGINT       NOT NULL COMMENT 'Номер останнього батчу, врахованого в групі; повтор цього батчу не додається вдруге',
    PRIMARY KEY (group_key)
) COMMENT = 'Результат стріму (етап 6.b): середній зріст і вага для кожної комбінації sport/medal/sex/country_noc - один рядок на групу'
"""

CREATE_LOG_TABLE = f"""
CREATE TABLE IF NOT EXISTS {LOG_TABLE} (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT 'Технічний ідентифікатор рядка журналу',
    source          VARCHAR(64)  NOT NULL COMMENT 'Звідки запис: athlete_bio або kafka:athlete_event_results',
    record_key      VARCHAR(64)  NULL     COMMENT 'Ключ запису: для події result_id|athlete_id, для атлета athlete_id; NULL, якщо ключ не визначити (битий JSON)',
    status          VARCHAR(16)  NOT NULL COMMENT 'accepted - запис враховано в результаті; rejected - відкинуто',
    quality_reason  VARCHAR(64)  NULL     COMMENT 'Причина відхилення (duplicate, weight_out_of_range, ...); NULL для accepted',
    raw_record      TEXT         NULL     COMMENT 'Вихідний запис без змін (JSON) - для аналізу та повторної обробки',
    kafka_partition INT          NULL     COMMENT 'Партиція Kafka, з якої прочитано подію (для athlete_bio - NULL)',
    kafka_offset    BIGINT       NULL     COMMENT 'Офсет повідомлення в партиції - точна адреса події в Kafka',
    batch_id        BIGINT       NULL     COMMENT 'Номер мікробатчу Spark (для athlete_bio - NULL)',
    processed_at    DATETIME(3)  NOT NULL COMMENT 'Коли запис оброблено',
    PRIMARY KEY (id),
    INDEX idx_dedup (source, status, record_key),
    INDEX idx_batch (source, batch_id)
) COMMENT = 'Журнал обробки: кожна подія з Kafka (прийнята чи відхилена) та кожен відхилений атлет з причиною. Служить памʼяттю дедуплікації та карантином'
"""

CREATE_BATCH_LOG_VIEW = f"""
CREATE OR REPLACE VIEW {BATCH_LOG_VIEW} AS
SELECT batch_id,
       COUNT(*)                  AS received,
       SUM(status = 'accepted')  AS accepted,
       SUM(status = 'rejected')  AS rejected,
       MIN(processed_at)         AS processed_at
FROM {LOG_TABLE}
WHERE source = '{SOURCE_EVENTS}'
GROUP BY batch_id
"""


def connect():
    """Нове підключення до MySQL; autocommit вимкнено - фіксуємо зміни самі."""
    return pymysql.connect(host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER,
                           password=MYSQL_PASSWORD, database=MYSQL_DB,
                           charset="utf8mb4", autocommit=False)


def execute(*statements):
    """Виконати SQL-команди в одній транзакції: або всі, або жодна."""
    with connect() as conn:
        with conn.cursor() as cur:
            for sql, *params in statements:
                cur.execute(sql, params[0] if params else None)
        conn.commit()


def create_tables():
    """Створити таблиці результату, журнал і VIEW, якщо їх ще немає."""
    execute((CREATE_RESULT_TABLE,), (CREATE_LOG_TABLE,), (CREATE_BATCH_LOG_VIEW,))


def drop_tables():
    """Видалити все, що створює стрім (використовується при повному скиданні)."""
    execute((f"DROP VIEW IF EXISTS {BATCH_LOG_VIEW}",),
            (f"DROP TABLE IF EXISTS {LOG_TABLE}",),
            (f"DROP TABLE IF EXISTS {RESULT_TABLE}",))


def delete_log_rows(source, batch_id=None):
    """Прибрати з журналу рядки джерела (і батчу, якщо вказано).

    Навіщо: якщо Spark повторює батч після збою, спершу прибираємо те, що цей
    батч встиг записати минулого разу, і записуємо заново - без дублів.
    """
    if batch_id is None:
        execute((f"DELETE FROM {LOG_TABLE} WHERE source = %s", (source,)))
    else:
        execute((f"DELETE FROM {LOG_TABLE} WHERE source = %s AND batch_id = %s",
                 (source, batch_id)))


def upsert_results(rows):
    """Записати групи в таблицю результату: нова група - вставка, наявна - оновлення.

    rows - список кортежів у порядку колонок нижче. Усе в одній транзакції:
    якщо програма впаде посередині, у таблиці не залишиться половини батчу.
    """
    cols = ["group_key", "sport", "medal", "sex", "country_noc", "avg_height",
            "avg_weight", "timestamp", "events_count", "sum_height", "sum_weight",
            "last_batch_id"]
    names = ", ".join(f"`{c}`" for c in cols)
    placeholders = ", ".join(["%s"] * len(cols))
    updates = ", ".join(f"`{c}` = new.`{c}`" for c in cols if c != "group_key")
    sql = (f"INSERT INTO {RESULT_TABLE} ({names}) VALUES ({placeholders}) AS new "
           f"ON DUPLICATE KEY UPDATE {updates}")
    with connect() as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
