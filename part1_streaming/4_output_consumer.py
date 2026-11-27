"""Читач вихідного топіку athlete_enriched_agg - показує результат етапу 6.а).

Ключ повідомлення = хеш групи (sport/medal/sex/country_noc). Читач зберігає
словник «ключ -> останнє значення»: якщо повідомлення групи прийде вдруге
(повтор батчу або новий перерахунок), воно просто замінить попереднє - дублів
у результаті не буде. Кожне повідомлення друкується одним рядком.
"""
import json

from kafka import KafkaConsumer

from configs import KAFKA_BOOTSTRAP, OUTPUT_TOPIC

consumer = KafkaConsumer(
    OUTPUT_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    key_deserializer=lambda k: k.decode("utf-8"),        # байти -> хеш групи
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),  # байти -> dict
    auto_offset_reset="earliest",   # показуємо й повідомлення, що вже накопичились
    group_id=None,                  # без групи споживачів: щоразу читаємо з початку
)

latest = {}   # ключ групи -> останнє значення
print(f"Слухаю топік '{OUTPUT_TOPIC}' (зупинка - Ctrl+C)")
try:
    for n, msg in enumerate(consumer, start=1):
        r = msg.value
        latest[msg.key] = r
        print(f"#{n:<6} key={msg.key[:8]}… {r['sport']:<20} {r['medal']:<9} {r['sex']:<7} "
              f"{r['country_noc']} avg_height={r['avg_height']:<7} avg_weight={r['avg_weight']:<7} "
              f"events={r['events_count']:<5} batch={r['batch_id']} {r['timestamp']} "
              f"| унікальних груп: {len(latest)}")
except KeyboardInterrupt:
    print(f"Зупинено. Унікальних груп: {len(latest)}")
finally:
    consumer.close()
