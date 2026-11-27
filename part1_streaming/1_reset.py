"""Повне скидання частини 1 - чистий запуск «з нуля».

Що робить:
  1. Видаляє і створює заново топіки Kafka:
       athlete_event_results - вхідні події (звичайний топік);
       athlete_enriched_agg  - результат, режим compaction: Kafka з часом лишає
                               лише ОСТАННЄ повідомлення для кожного ключа (групи).
  2. Видаляє чекпоінт стріму.
  3. Видаляє таблиці, які створює стрім (результат, журнал, VIEW).

Чому все разом: після видалення чекпоінту Spark знову нумерує батчі з 0.
Якби старі таблиці залишились, новий батч 0 сприйняв би рядки старого батчу 0
як «свої» і видалив би їх. Тому чекпоінт і таблиці скидаються тільки разом.

Для звичайного перезапуску після збою цей скрипт НЕ потрібен - достатньо
знову запустити 3_streaming_pipeline.py: він продовжить з місця зупинки.
"""
import shutil
import time

from kafka.admin import KafkaAdminClient, NewTopic

import mysql_utils
from configs import KAFKA_BOOTSTRAP, INPUT_TOPIC, OUTPUT_TOPIC, CHECKPOINT_DIR

print("=" * 60)
print("  СКИДАННЯ ЧАСТИНИ 1".center(60))
print("=" * 60)

# --- 1. Топіки Kafka ---------------------------------------------------------------
print(f"[1/3] Kafka ({KAFKA_BOOTSTRAP}):")
admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)

existing = [t for t in (INPUT_TOPIC, OUTPUT_TOPIC) if t in admin.list_topics()]
if existing:
    admin.delete_topics(existing)
    # Видалення в Kafka асинхронне - чекаємо, поки топіки справді зникнуть
    while any(t in admin.list_topics() for t in existing):
        time.sleep(1)
    print(f"      🗑  видалено: {', '.join(existing)}")

# 3 партиції - Spark читає їх паралельно
admin.create_topics([
    NewTopic(INPUT_TOPIC, num_partitions=3, replication_factor=1),
    NewTopic(OUTPUT_TOPIC, num_partitions=3, replication_factor=1,
             topic_configs={"cleanup.policy": "compact"}),
])
print(f"      ✅ створено: {INPUT_TOPIC}")
print(f"      ✅ створено: {OUTPUT_TOPIC} (compaction)")
admin.close()

# --- 2. Чекпоінт стріму ----------------------------------------------------------------
print("[2/3] Чекпоінт стріму:")
shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
print(f"      🗑  {CHECKPOINT_DIR}")

# --- 3. Таблиці MySQL, які створює стрім ------------------------------------------------
print("[3/3] MySQL:")
mysql_utils.drop_tables()
print("      🗑  athlete_enriched_agg, processing_log, batch_log (VIEW)")

print("=" * 60)
print("  Готово - можна запускати 3_streaming_pipeline.py".center(60))
print("=" * 60)
