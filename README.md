# Фінальний проєкт: Data Engineering

## Про проєкт

Проєкт складається з двох частин на одних і тих самих даних про олімпійських атлетів
(`athlete_bio` - фізичні дані, `athlete_event_results` - результати змагань):

1. **End-to-End Streaming Pipeline** - Spark Structured Streaming читає результати змагань з Kafka,
   збагачує їх фізичними даними атлетів з MySQL і рахує середній зріст і вагу для кожної комбінації
   вид спорту / медаль / стать / країна; результат пишеться у Kafka-топік і в MySQL.
2. **Batch Data Lake** - багатошаровий data lake (landing → bronze → silver → gold) на Spark
   під керуванням Airflow.

Усе середовище (MySQL, Kafka, Airflow + Spark) працює локально в Docker і піднімається одним
`docker-compose.yaml`, без залежності від зовнішніх серверів, крім FTP, з якого частина 2 завантажує CSV.

**Зміст:**
[Середовище](#середовище) ·
[Структура проєкту](#структура-проєкту) ·
[Запуск](#запуск) ·
[Частина 1](#частина-1-end-to-end-streaming-pipeline) ·
[Частина 2](#частина-2-batch-data-lake)

---

## Середовище

Сервіси з [docker-compose.yaml](docker-compose.yaml):

| Сервіс | Образ | Порт | Призначення |
|---|---|---|---|
| `mysql` (`fp_mysql`) | `mysql:8.4` | 3306 | база `olympic_dataset`. При першому старті скрипти з [mysql/init/](mysql/init/) створюють таблиці `athlete_bio` і `athlete_event_results` та завантажують у них CSV з `input_data/` (джерело: `https://ftp.goit.study/neoversity/`). Сюди ж стрім пише результат - таблицю `athlete_enriched_agg` |
| `kafka` (`fp_kafka`) | `apache/kafka:3.9.0` | 9092 | брокер у режимі KRaft (без ZooKeeper), без автентифікації; топіки `athlete_event_results` і `athlete_enriched_agg` без префіксів |
| `airflow` (`fp_airflow`) | збирається з [Dockerfile.airflow](Dockerfile.airflow): `apache/airflow:2.10.5-python3.11` + Java 17 + pyspark 4.2.0 (та сама версія, що в частині 1) + провайдер Spark 5.0.0 (решта версій - з constraints-файлу Airflow) | 8080 | Airflow standalone, Spark працює в тому самому контейнері. `SparkSubmitOperator` працює через `conn_id = spark_default` (`master local[*]`, задано змінною `AIRFLOW_CONN_SPARK_DEFAULT`); папка `part2_batch/` змонтована в контейнер як `/opt/airflow/dags`, папка `data/` (data lake) - як `/opt/airflow/data`. UI: `admin` / `admin` |

**Облікові дані** зберігаються лише у файлі `.env` (у репозиторій не потрапляє, шаблон - [.env.example](.env.example)).
Compose передає їх у контейнер MySQL через `env_file`, код читає через `python-dotenv` ([configs.py](part1_streaming/configs.py)).

| Змінна | Приклад | Для чого |
|---|---|---|
| `MYSQL_ROOT_PASSWORD` | `change_me` | пароль root у контейнері MySQL |
| `MYSQL_DATABASE` | `olympic_dataset` | база, яку створює контейнер; з нею працює код |
| `MYSQL_USER`, `MYSQL_PASSWORD` | `olympic` / `change_me` | користувач, під яким працюють скрипти |
| `MYSQL_HOST`, `MYSQL_PORT` | `localhost`, `3306` | адреса MySQL для скриптів з хоста |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | адреса Kafka для скриптів з хоста |

---

## Структура проєкту

```
.
├── README.md                       # опис проєкту, запуск, результати та скриншоти
├── docker-compose.yaml             # середовище: MySQL + Kafka + Airflow (зі Spark)
├── Dockerfile.airflow              # образ Airflow + Java + Spark для SparkSubmitOperator
├── .env.example                    # шаблон налаштувань і паролів (копіюється в .env)
├── .gitignore                      # що не потрапляє в репозиторій: .env, data/, checkpoints/, .venv/
├── requirements.txt                # Python-залежності для частини 1
│
├── mysql/init/                     # виконується MySQL при першому старті
│   ├── 00_copy_csv.sh              #   копіює CSV у папку, звідки MySQL дозволяє завантаження
│   └── 01_load_olympic_dataset.sql #   створює таблиці (з коментарями до колонок) і вантажить CSV
├── input_data/                     # CSV для MySQL (частина 1): athlete_bio.csv, athlete_event_results.csv;
│                                   #   ті самі файли, що на FTP
│
├── part1_streaming/                # ЧАСТИНА 1 - запускається з хоста (.venv)
│   ├── configs.py                  #   налаштування: адреси, паролі з .env, імена топіків і таблиць
│   ├── quality.py                  #   правила очищення та перевірки якості даних
│   ├── mysql_utils.py              #   створення таблиць, upsert результату, журнал
│   ├── 1_reset.py                  #   чистий старт: топіки, чекпоінт, вихідні таблиці
│   ├── 2_mysql_to_kafka.py         #   етап 3: події з MySQL -> Kafka-топік
│   ├── 3_streaming_pipeline.py     #   етапи 1-6: стрім, join, середні, запис у Kafka і MySQL
│   └── 4_output_consumer.py        #   друк вихідного Kafka-топіку
│
├── part2_batch/                    # ЧАСТИНА 2 - змонтовано в Airflow як /opt/airflow/dags
│   ├── project_solution.py         #   етап 4: DAG fp_batch_datalake (три SparkSubmitOperator)
│   ├── landing_to_bronze.py        #   етап 1: FTP -> landing (csv) -> bronze (parquet)
│   ├── bronze_to_silver.py         #   етап 2: clean_text, перевірки, дедуплікація -> silver + quarantine
│   ├── silver_to_gold.py           #   етап 3: join, середні зріст і вага, timestamp -> gold
│   ├── lake_config.py              #   шляхи шарів, список таблиць, SparkSession
│   ├── lake_quality.py             #   правила очищення та перевірки якості
│   └── .airflowignore              #   Airflow не розбирає Spark jobs як DAG
├── data/                           # data lake частини 2 (створюється скриптами, не комітиться)
│   └── landing/ bronze/ silver/ quarantine/ gold/
├── checkpoints/                    # чекпоінт стріму частини 1 (не комітиться)
└── img/                            # скриншоти результатів
```

---

## Запуск

**Потрібно:** Docker Desktop (≥ 6 GB пам'яті), Python 3.13, Java 21 (`brew install openjdk@21`),
CSV-файли `athlete_bio.csv` і `athlete_event_results.csv` у папці `input_data/` (для частини 1;
частина 2 завантажує CSV з FTP сама, Python і Java на хості їй не потрібні - усе працює в контейнері).

### 1. Підготовка (один раз)

```bash
cp .env.example .env                          # задати свої паролі
docker compose up -d --build                  # MySQL + Kafka + Airflow (перший раз ~5 хв)
docker compose ps                             # fp_mysql має стати (healthy) - CSV завантажено

python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

> Лише для частини 1 достатньо `docker compose up -d mysql kafka`.

### 2. Частина 1 - Streaming (3 термінали, з активованим `.venv`)

```bash
python part1_streaming/1_reset.py              # чистий старт: топіки, чекпоінт, вихідні таблиці
python part1_streaming/3_streaming_pipeline.py # T1: стрім (дочекатися "Стрім запущено")
python part1_streaming/4_output_consumer.py    # T2: друк вихідного топіку
python part1_streaming/2_mysql_to_kafka.py     # T3: події MySQL -> Kafka
```

Результат - таблиця `athlete_enriched_agg` у MySQL і топік `athlete_enriched_agg` у Kafka.
Зупинка - `Ctrl+C`. Повторний запуск `3_streaming_pipeline.py` без `1_reset.py` продовжує з місця зупинки.

### 3. Частина 2 - Batch Data Lake

Браузер → http://localhost:8080 (`admin` / `admin`) → DAG `fp_batch_datalake` → ▶ Trigger DAG.
Задачі виконуються по черзі (`landing_to_bronze` → `bronze_to_silver` → `silver_to_gold`, разом близько хвилини).
CSV завантажуються з FTP під час кожного запуску, `input_data/` для частини 2 не потрібна.
Результат - папки `data/landing`, `data/bronze`, `data/silver`, `data/quarantine`, `data/gold/avg_stats`.
Повторний запуск перезаписує шари, дублів не додає.

Кожну job можна запустити й окремо, без Airflow:

```bash
docker exec fp_airflow spark-submit --master 'local[*]' /opt/airflow/dags/landing_to_bronze.py
```

### 4. Зупинка

```bash
docker compose down        # зупинити контейнери (дані MySQL збережуться)
docker compose down -v     # ще й видалити дані MySQL (наступний старт завантажить CSV заново)
```

---

## Частина 1. End-to-End Streaming Pipeline

**Задача.** Букмекерській конторі потрібні ознаки для ML-моделей: середній зріст і вага атлетів
для кожної комбінації *вид спорту / медаль (або її відсутність) / стать / країна*.
Фізичні дані атлетів лежать у MySQL, результати змагань надходять потоком через Kafka.
Результат треба оновлювати якомога швидше, тому обробка потокова.

### Етапи завдання та їх реалізація

Кожен етап позначено в коді коментарем `# Етап N`.

| Етап | Що зроблено | Файл |
|---|---|---|
| 1. Дані атлетів з MySQL | Spark читає таблицю `athlete_bio` через JDBC | `3_streaming_pipeline.py` |
| 2. Фільтрація | залишаються атлети, у яких зріст і вага є числами в допустимих межах ([правила](#правила-очищення-та-перевірки-якості)) | `quality.py`, `3_streaming_pipeline.py` |
| 3. Результати змагань через Kafka | події з таблиці `athlete_event_results` надсилаються в топік `athlete_event_results`; стрім читає топік і розкладає JSON на 11 окремих колонок | `2_mysql_to_kafka.py`, `3_streaming_pipeline.py` |
| 4. Об'єднання | події з'єднуються з даними атлетів за `athlete_id` (broadcast join) | `3_streaming_pipeline.py` |
| 5. Середні показники | середній зріст і вага для кожної комбінації `sport`, `medal`, `sex`, `country_noc` + час розрахунку `timestamp` | `3_streaming_pipeline.py` |
| 6. Запис результату | у `foreachBatch`: (a) у Kafka-топік `athlete_enriched_agg`, (b) у таблицю MySQL `athlete_enriched_agg` | `3_streaming_pipeline.py` |

Країна атлета береться з `athlete_bio`. Країна з події (за яку збірну виступав) зберігається окремо як `event_country_noc`.

### Архітектура (C4, рівень 2 - контейнери)

```mermaid
flowchart LR
    subgraph HOST["Хост: Python .venv + Spark 4.2 (local[*])"]
        P2["<b>2_mysql_to_kafka.py</b><br/>[Spark batch]<br/>відправляє події в Kafka"]
        P3["<b>3_streaming_pipeline.py</b><br/>[Spark Structured Streaming]<br/>етапи 1-6, foreachBatch"]
        P4["<b>4_output_consumer.py</b><br/>[kafka-python]<br/>друкує результат"]
        CP[("checkpoints/<br/>офсети Kafka")]
    end

    subgraph MYSQL["MySQL 8.4 - olympic_dataset  [Docker: fp_mysql]"]
        BIO[("athlete_bio<br/>фізичні дані атлетів")]
        EVT[("athlete_event_results<br/>результати змагань")]
        AGG[("athlete_enriched_agg<br/><b>результат</b>: 1 рядок на групу")]
        LOG[("processing_log<br/>журнал: прийняті / відхилені")]
        BL[["batch_log (VIEW)<br/>баланс по батчах"]]
    end

    subgraph KAFKA["Kafka 3.9, KRaft  [Docker: fp_kafka]"]
        TIN[/"athlete_event_results<br/>вхідні події"/]
        TOUT[/"athlete_enriched_agg<br/>результат, compaction"/]
    end

    EVT -- "JDBC read" --> P2
    P2 -- "JSON, key = athlete_id" --> TIN
    BIO -- "етап 1: JDBC read (1 раз, cache)" --> P3
    TIN -- "етап 3: readStream" --> P3
    P3 <-->|"офсети"| CP
    P3 -- "етап 6.b: upsert" --> AGG
    P3 -- "кожен запис + причина" --> LOG
    LOG -.-> BL
    P3 -- "етап 6.a: key = хеш групи" --> TOUT
    TOUT --> P4

    classDef app fill:#cce5ff,stroke:#007bff,color:#000
    classDef db fill:#d4edda,stroke:#28a745,color:#000
    classDef topic fill:#fff3cd,stroke:#d39e00,color:#000
    class P2,P3,P4 app
    class BIO,EVT,AGG,LOG,BL,CP db
    class TIN,TOUT topic
```

### Що відбувається з кожним записом

```mermaid
flowchart TD
    A["athlete_bio з MySQL"] --> A1["нормалізація<br/>(пробіли, регістр, текст → число)"]
    A1 --> A2{"правила якості<br/>атлета"}
    A2 -- "порушено" --> LOGR1[("processing_log<br/>rejected + причина")]
    A2 -- "OK" --> REF["довідник атлетів<br/>(broadcast, cache)"]

    K["подія з Kafka<br/>(батч ≤ 50 000)"] --> K1["JSON → колонки,<br/>нормалізація"]
    K1 --> K2{"правила якості<br/>події"}
    K2 -- "порушено" --> LOGR2[("processing_log<br/>rejected + причина")]
    K2 -- "OK" --> K4{"join з довідником<br/>за athlete_id"}
    REF -.-> K4
    K4 -- "атлета немає /<br/>його дані відхилено" --> LOGR2
    K4 -- "OK" --> K3{"ключ result_id|athlete_id<br/>уже прийнято?"}
    K3 -- "так: duplicate" --> LOGR2
    K3 -- "ні" --> ACC[("processing_log<br/>accepted")]
    ACC --> G["етап 5: сума і кількість<br/>по групі в батчі"]
    G --> M{"група вже оновлена<br/>цим batch_id?"}
    M -- "так (повтор батчу)" --> SKIP["не додаємо вдруге"]
    M -- "ні" --> UP[("athlete_enriched_agg<br/>avg = сума / кількість")]
    UP --> KO[/"Kafka athlete_enriched_agg"/]
    SKIP --> KO

    classDef bad fill:#f8d7da,stroke:#c82333,color:#000
    classDef good fill:#d4edda,stroke:#28a745,color:#000
    class LOGR1,LOGR2 bad
    class ACC,UP,KO good
```

### Таблиці MySQL

```mermaid
erDiagram
    athlete_bio ||--o{ athlete_event_results : "athlete_id"
    athlete_bio ||--o{ processing_log : "відхилені атлети"
    athlete_event_results ||--|| processing_log : "кожна подія (через Kafka)"
    processing_log ||--o{ athlete_enriched_agg : "прийняті події -> групи"
    processing_log ||--o{ batch_log : "VIEW: підсумок по batch_id"

    athlete_bio {
        int athlete_id PK
        varchar name
        varchar sex
        varchar height "текст, як у джерелі"
        varchar weight "текст, як у джерелі"
        varchar country_noc
    }
    athlete_event_results {
        bigint result_id
        int athlete_id FK
        varchar sport
        varchar medal
        varchar country_noc "країна виступу"
        varchar edition
    }
    athlete_enriched_agg {
        char group_key PK "SHA-256 групи"
        varchar sport
        varchar medal
        varchar sex
        char country_noc
        double avg_height
        double avg_weight
        datetime timestamp
        bigint events_count
        double sum_height
        double sum_weight
        bigint last_batch_id
    }
    processing_log {
        bigint id PK
        varchar source "athlete_bio / kafka"
        varchar record_key "result_id|athlete_id"
        varchar status "accepted / rejected"
        varchar quality_reason
        text raw_record
        int kafka_partition
        bigint kafka_offset
        bigint batch_id
        datetime processed_at
    }
    batch_log {
        bigint batch_id
        bigint received
        bigint accepted
        bigint rejected
    }
```

Зв'язки з `processing_log` і `athlete_enriched_agg` логічні (через ключі записів і груп), без зовнішніх ключів у БД.
Кожна колонка має коментар у самій БД (`SHOW FULL COLUMNS FROM <таблиця>`). Опис колонок:

<details>
<summary><b>athlete_bio</b> - фізичні дані атлетів (вхідна, з <code>athlete_bio.csv</code>)</summary>

| Колонка | Тип | Опис |
|---|---|---|
| `athlete_id` | INT, PK | ідентифікатор атлета, ключ для join з результатами змагань |
| `name` | VARCHAR | ім'я атлета |
| `sex` | VARCHAR | стать: `Male` / `Female` |
| `born` | VARCHAR | дата народження (текст, як у джерелі) |
| `height` | VARCHAR | зріст, см; текст, як у джерелі: бувають порожні та нечислові значення |
| `weight` | VARCHAR | вага, кг; текст, як у джерелі: бувають порожні значення, діапазони `"58-60"`, переліки |
| `country` | VARCHAR | країна (назва) |
| `country_noc` | VARCHAR | країна атлета, код Національного олімпійського комітету (NOC) |
| `description`, `special_notes` | TEXT | опис і примітки (у розрахунку не використовуються) |

</details>

<details>
<summary><b>athlete_event_results</b> - результати змагань (вхідна, з <code>athlete_event_results.csv</code>; надсилається в Kafka)</summary>

| Колонка | Тип | Опис |
|---|---|---|
| `edition`, `edition_id` | VARCHAR, INT | Олімпіада, напр. `1908 Summer Olympics`, та її ідентифікатор |
| `country_noc` | VARCHAR | країна, за яку атлет виступав у цьому змаганні (у стрімі - `event_country_noc`) |
| `sport` | VARCHAR | вид спорту |
| `event` | VARCHAR | дисципліна, напр. `100 metres, Men` |
| `result_id` | BIGINT | ідентифікатор змагання (дисципліна на конкретній Олімпіаді) |
| `athlete`, `athlete_id` | VARCHAR, INT | ім'я та ідентифікатор атлета (зв'язок з `athlete_bio`) |
| `pos` | VARCHAR | місце або статус: `1`, `=3`, `DNS`, `DNF` тощо |
| `medal` | VARCHAR | `Gold` / `Silver` / `Bronze`; порожньо - без медалі |
| `isTeamSport` | VARCHAR | командний вид: `True` / `False` |

</details>

<details>
<summary><b>athlete_enriched_agg</b> - результат: один рядок на групу (створює стрім)</summary>

| Колонка | Тип | Опис |
|---|---|---|
| `group_key` | CHAR(64), PK | SHA-256 від `sport\|medal\|sex\|country_noc` у нижньому регістрі; також key повідомлення в Kafka |
| `sport` | VARCHAR | вид спорту |
| `medal` | VARCHAR | `Gold` / `Silver` / `Bronze` / `No medal` |
| `sex` | VARCHAR | стать атлета (з `athlete_bio`) |
| `country_noc` | CHAR(3) | країна атлета, код NOC (з `athlete_bio`) |
| `avg_height` | DOUBLE | середній зріст, см = `sum_height / events_count` |
| `avg_weight` | DOUBLE | середня вага, кг = `sum_weight / events_count` |
| `timestamp` | DATETIME(3) | коли середні пораховано (останнє оновлення групи) |
| `events_count` | BIGINT | скільки виступів враховано в середніх |
| `sum_height`, `sum_weight` | DOUBLE | накопичені суми зросту й ваги для інкрементного перерахунку |
| `last_batch_id` | BIGINT | номер останнього батчу, врахованого в групі; повтор цього батчу не додається вдруге |

</details>

<details>
<summary><b>processing_log</b> - журнал обробки (створює стрім)</summary>

| Колонка | Тип | Опис |
|---|---|---|
| `id` | BIGINT, PK | технічний ідентифікатор рядка |
| `source` | VARCHAR | звідки запис: `athlete_bio` або `kafka:athlete_event_results` |
| `record_key` | VARCHAR | ключ запису: для події `result_id\|athlete_id`, для атлета `athlete_id`; NULL, якщо ключ не визначити (битий JSON) |
| `status` | VARCHAR | `accepted` - враховано в результаті, `rejected` - відкинуто |
| `quality_reason` | VARCHAR | причина відхилення (`duplicate`, `weight_not_numeric`, ...); NULL для `accepted` |
| `raw_record` | TEXT | вихідний запис без змін (JSON) - для аналізу та повторної обробки |
| `kafka_partition`, `kafka_offset` | INT, BIGINT | точна адреса повідомлення в Kafka (для `athlete_bio` - NULL) |
| `batch_id` | BIGINT | номер мікробатчу Spark (для `athlete_bio` - NULL) |
| `processed_at` | DATETIME(3) | коли запис оброблено |

Індекси: `(source, status, record_key)` - пошук уже прийнятих ключів (дедуплікація),
`(source, batch_id)` - видалення записів батчу при його повторі.

</details>

<details>
<summary><b>batch_log</b> (VIEW) - баланс по батчах, обчислюється з <code>processing_log</code></summary>

| Колонка | Опис |
|---|---|
| `batch_id` | номер мікробатчу |
| `received`, `accepted`, `rejected` | скільки подій отримано, прийнято, відхилено (`received = accepted + rejected`) |
| `processed_at` | час обробки батчу |

</details>

### Правила очищення та перевірки якості

Правила зібрані в [quality.py](part1_streaming/quality.py). Спочатку значення нормалізуються (нічого не відкидається),
потім кожен рядок отримує `quality_reason` - перше порушене правило. Коректні рядки йдуть у розрахунок,
решта - у журнал `processing_log` з причиною. Перевіряються лише поля, що впливають на результат.

**Нормалізація**

| Що | Приклад |
|---|---|
| пробіли по краях (включно з нерозривним `\u00A0`) прибираються, кілька пробілів поспіль → один | `"56\u00A0"` → `"56"`, `"Art  Competitions"` → `"Art Competitions"` |
| порожній рядок або рядок з пробілів → NULL | `"   "` → NULL |
| десяткова кома → крапка (лише формат `цифри,1-2 цифри`) | `"77,5"` → `77.5` |
| текст → число через `try_cast` (не число → NULL, програма не падає) | `"58-60"`, `"66, 67"` → NULL |
| стать → `Male` / `Female`, країна → верхній регістр | `" male "` → `Male`, `"usa"` → `USA` |
| медаль: NULL, `""`, пробіли, `"no medal"` у будь-якому регістрі → `No medal`; інше → формат `Gold` | `"silver"` → `Silver` |

Регулярний вираз «прибрати все, крім цифр» свідомо не використовується: `"58-60"` стало б `5860`.

**Валідація.** Межі взято з фізіології людини, а не підігнано під поточні дані; вони задаються константами в `quality.py`.

| Набір | Причина відхилення | Умова |
|---|---|---|
| атлет | `missing_athlete_id`, `invalid_athlete_id` | немає ключа / ключ ≤ 0 |
| атлет | `duplicate_athlete_id` | ключ трапляється кілька разів: відкидаються всі версії (невідомо, яка правильна; інакше join розмножив би події) |
| атлет | `height_missing`, `height_not_numeric`, `height_out_of_range` | порожньо / не число / поза **100-250 см** (ловить і від'ємні значення, і зріст у метрах `1.85`) |
| атлет | `weight_missing`, `weight_not_numeric`, `weight_out_of_range` | порожньо / не число / поза **20-250 кг** |
| атлет | `sex_missing`, `invalid_sex` | не `Male` / `Female` |
| атлет | `country_noc_missing`, `invalid_country_noc` | не 3 великі літери |
| подія | `broken_json` | повідомлення не є валідним JSON |
| подія | `missing_result_id`, `missing_athlete_id`, `invalid_id` | немає ключа / не ціле / ≤ 0 |
| подія | `missing_sport` | порожній вид спорту |
| подія | `invalid_medal` | не з `Gold, Silver, Bronze, No medal` (напр. `"Platinum"`, `"none"`) |
| подія | `athlete_not_found` / `athlete_bio_rejected` | атлета немає в довіднику / його дані відхилено |
| подія | `duplicate` | виступ `result_id\|athlete_id` уже прийнято раніше |

### Дедуплікація та повторні запуски без дублів

**Що таке дубль.** Виступ - це один атлет в одному змаганні. Його ключ - пара `result_id` (змагання)
і `athlete_id` (атлет), у коді записана одним рядком `result_id|athlete_id`. Дубль - подія з тим самим ключем,
що й уже прийнята. Різні змагання одного атлета дублями не є. Дубль перевіряється останнім (див. схему вище):
спершу відкидаються події з помилками, тому `duplicate` - це завжди повтор уже прийнятого виступу.

**Яка версія лишається.** Перша за адресою в Kafka (партиція, офсет). Події одного атлета мають однаковий key
(`athlete_id`), тому завжди потрапляють в одну партицію в тому самому порядку, і «перша» щоразу та сама.
Інші версії записуються в журнал з причиною `duplicate`, мовчки нічого не відкидається.
Перевірка йде і всередині батчу, і проти всіх ключів, прийнятих раніше (`processing_log`, статус `accepted`).

| Ситуація | Що захищає |
|---|---|
| стрім упав і перезапустився | чекпоінт: Spark продовжує з останнього обробленого офсету |
| ті самі дані надіслали в Kafka ще раз | ключ уже прийнято → `duplicate` |
| збій посеред запису, Spark повторює батч | на початку батчу видаляються рядки журналу цього `batch_id`; група з `last_batch_id` = цей батч не оновлюється вдруге |
| повтор публікації в Kafka | key = хеш групи; топік з compaction лишає останнє значення кожної групи; читач тримає «ключ → останнє значення» |

`1_reset.py` очищає топіки, чекпоінт і вихідні таблиці **разом**: після видалення чекпоінту Spark знову
нумерує батчі з 0, і старі рядки з тими самими `batch_id` інакше сприйнялися б як «свої».

### Як рахується середнє

У `athlete_enriched_agg` зберігаються не лише середні, а й `sum_height`, `sum_weight`, `events_count`.
Кожен батч додає свої суми: `avg = (стара сума + сума батчу) / (стара кількість + кількість батчу)`.
Батч обробляє лише нові дані, історія не перечитується, а середнє точне по всіх подіях.
Середнє рахується по **виступах**, а не по атлетах: якщо атлет мав у групі три старти (наприклад, три дисципліни
плавання), його зріст і вага входять у середнє тричі. Так виходить, бо спершу кожна подія з'єднується з даними
атлета (етап 4), а вже потім рахуються середні (етап 5).

### Результати та скриншоти

Отримано **10 905 груп** з 226 839 прийнятих подій (з 316 834).

#### 1. Результат у базі даних

Етап 6 b) завдання - запис результату в базу даних. Перші 20 рядків таблиці `athlete_enriched_agg` у MySQL без фільтрів, упорядковані за
`sport, medal, sex, country_noc`. Колонки відповідають вихідному формату завдання: група
(вид спорту, медаль або її відсутність, стать, країна), середній зріст `avg_height`,
середня вага `avg_weight` і час розрахунку `timestamp`. Кожна група - рівно один рядок
з актуальним значенням.

![MySQL - таблиця результату athlete_enriched_agg](img/p1_01_mysql_result.png)

#### 2. Дані з вихідного Kafka-топіку

Етап 6 а) завдання - запис результату у вихідний Kafka-топік. Вивід `4_output_consumer.py`, який читає топік `athlete_enriched_agg`. Кожен рядок - одне повідомлення:
`key` (хеш групи), група, середні зріст і вага, кількість подій, номер батчу та час розрахунку.
Лічильник «унікальних груп» показує, що повторні повідомлення тієї самої групи замінюють попереднє
значення, а не додають дубль.

![Kafka - повідомлення вихідного топіку athlete_enriched_agg](img/p1_02_kafka_output.png)

#### 3. Баланс записів по батчах

VIEW `batch_log`: для кожного мікробатчу отримано = прийнято + відхилено, жодна подія не загубилась.
Сума `received` по всіх батчах = 316 834, стільки подій надіслано в Kafka.

![MySQL - баланс записів по батчах (batch_log)](img/p1_03_batch_log.png)

#### 4. Причини відхилення

Журнал `processing_log`, згрупований за джерелом, статусом і причиною:

| Джерело | Причина | Кількість | Що означає | Чому відкидається |
|---|---|---|---|---|
| `athlete_bio` | `height_missing` | 50 749 | в атлета не вказано зріст (у всіх таких записів порожня і вага) | без зросту й ваги атлет не може брати участь у розрахунку середніх |
| `athlete_bio` | `weight_not_numeric` | 958 | вага не є одним числом: діапазон (`"58-60"`, 937 записів) або перелік (`"66, 67"`, 21) | однозначного значення немає; вигадане число (середнє діапазону) спотворило б дані |
| події | `athlete_bio_rejected` | 89 938 | атлет події є в довіднику, але його дані відхилено (дві причини вище); сюди ж потрапляють і повтори таких подій | немає коректних зросту й ваги для розрахунку |
| події | `duplicate` | 50 | виступ `result_id\|athlete_id` уже **прийнято** раніше | інакше атлет був би врахований у середньому двічі |
| події | `athlete_not_found` | 7 | атлета з таким `athlete_id` немає в довіднику взагалі | нема з чим об'єднати: невідомі стать, країна, зріст, вага |

Решта правил (`broken_json`, `missing_sport`, `invalid_medal`, `height_out_of_range` тощо) на цих даних не спрацювали:
таких порушень у джерелі немає, але правила діють, якщо вони з'являться.

**Чому відхилено так багато.** У третини атлетів (50 749) у джерелі немає ні зросту, ні ваги.
Це переважно учасники ранніх Олімпіад, коли фізичні дані не фіксували:

| Олімпіади | Подій | З них без зросту атлета |
|---|---|---|
| до 1960 | 74 155 | 61 280 (82,6 %) |
| 1960-1989 | 92 098 | 7 355 (8,0 %) |
| 1990 і пізніше | 150 574 | 18 749 (12,5 %) |

Тому майже всі 89 938 відхилених подій - це виступи таких атлетів. Порахувати для них середній зріст і вагу
неможливо, а підставляти вигадані значення означало б спотворити результат.

![MySQL - прийняті та відхилені записи за причинами](img/p1_04_quality_reasons.png)

### Обмеження

| Обмеження | Наслідок |
|---|---|
| довідник атлетів читається один раз при старті | атлет, доданий пізніше, не підхопиться до перезапуску; його події будуть у журналі як `athlete_not_found` з `raw_record`, їх можна переобробити |
| 413 «конфліктних» дублів (той самий виступ, різні версії; у 33 різна медаль) | лишається перша версія; виправити можна лише в джерелі |
| пам'ять дедуплікації - усі прийняті ключі | для нескінченного потоку знадобилося б обмеження за часом події (у подій є лише рік Олімпіади) |
| зберігання в Kafka обмежене (типово 7 днів) | якщо стрім стоїть довше, непрочитані події зникнуть |
| стрім має працювати в одному екземплярі | два екземпляри на одному чекпоінті конфліктують |

---

## Частина 2. Batch Data Lake

**Задача.** Ті самі ознаки, що в частині 1 (середній зріст і вага атлетів для кожної комбінації
*вид спорту / медаль / стать / країна*), але обробка пакетна: дані проходять через багатошаровий
data lake (landing → bronze → silver → gold). Кожен перехід між шарами - окрема Spark job,
Airflow DAG запускає їх по черзі. Джерело - CSV-файли на FTP `https://ftp.goit.study/neoversity/`.

### Етапи завдання та їх реалізація

Кожен етап позначено в коді коментарем `# Етап N`.

| Етап | Що зроблено | Файл |
|---|---|---|
| 1. landing → bronze | обидва CSV завантажуються з FTP функцією `download_data` у `landing/{table}/` без змін; Spark читає CSV і пише parquet у `bronze/{table}` | `landing_to_bronze.py` |
| 2. bronze → silver | числові колонки → числа через `try_cast`; функція `clean_text` (Spark UDF) для всіх текстових колонок; нормалізація та [перевірка якості](#правила-очищення-та-перевірки-якості-1); дедуплікація; коректні рядки → `silver/{table}`, відхилені → `quarantine/{table}` з причиною | `bronze_to_silver.py`, `lake_quality.py` |
| 3. silver → gold | join `silver/athlete_bio` і `silver/athlete_event_results` за `athlete_id`; середні `weight` і `height` для кожної комбінації `sport`, `medal`, `sex`, `country_noc`; колонка `timestamp` - час виконання; запис у `gold/avg_stats` | `silver_to_gold.py` |
| 4. DAG | DAG `fp_batch_datalake`: три `SparkSubmitOperator` (`conn_id = spark_default`) запускаються послідовно | `project_solution.py` |

Кожна job виводить фінальний DataFrame командою `df.show()` - його видно в лозі задачі Airflow.
Усі записи йдуть у режимі `overwrite`: повторний запуск DAG перераховує шари заново, а не дописує дублі.

### Шари data lake

Корінь - змінна `LAKE_ROOT` (`/opt/airflow/data` у контейнері = папка `data/` на хості). Папки створюють самі скрипти;
`{table}` - `athlete_bio` або `athlete_event_results`.

| Шар (папка в `data/`) | Що містить | Що змінюється порівняно з попереднім |
|---|---|---|
| `landing/{table}/{table}.csv` | файл з FTP байт у байт | нічого |
| `bronze/{table}/` | ті самі рядки й колонки у форматі parquet, усі значення - текст | з назви першої колонки прибрано BOM (`athlete_event_results.csv` починається з невидимого символу `\ufeff`); додано технічну колонку `source_row` - порядок рядка у файлі |
| `silver/{table}/` | лише коректні рядки, числа - числового типу | `try_cast`, `clean_text`, нормалізація, перевірка, дедуплікація |
| `quarantine/{table}/` | відхилені рядки в тому вигляді, як вони були в bronze, + `quality_reason` | нічого не губиться: видно, яке саме значення не пройшло перевірку |
| `gold/avg_stats/` | один рядок на групу `sport, medal, sex, country_noc` | join, середні, `timestamp`; очищення тут немає |

### Архітектура (C4, рівень 2 - контейнери)

```mermaid
flowchart LR
    FTP[/"FTP ftp.goit.study<br/>athlete_bio.csv<br/>athlete_event_results.csv"/]

    subgraph AF["Airflow 2.10 standalone + Spark 4.2 local[*]  [Docker: fp_airflow]"]
        DAG["<b>DAG fp_batch_datalake</b><br/>[project_solution.py]<br/>3 × SparkSubmitOperator"]
        J1["<b>landing_to_bronze.py</b><br/>[Spark job]<br/>етап 1"]
        J2["<b>bronze_to_silver.py</b><br/>[Spark job + UDF clean_text]<br/>етап 2"]
        J3["<b>silver_to_gold.py</b><br/>[Spark job]<br/>етап 3"]
    end

    subgraph LAKE["Data lake: том ./data → /opt/airflow/data"]
        LND[("landing/<br/>csv")]
        BRZ[("bronze/<br/>parquet, текст")]
        SLV[("silver/<br/>parquet, типи")]
        QRN[("quarantine/<br/>відхилені + причина")]
        GLD[("gold/avg_stats<br/><b>результат</b>")]
    end

    DAG -- "1" --> J1
    DAG -- "2" --> J2
    DAG -- "3" --> J3
    FTP -- "HTTPS download_data" --> J1
    J1 --> LND
    LND --> J1
    J1 --> BRZ
    BRZ --> J2
    J2 --> SLV
    J2 --> QRN
    SLV --> J3
    J3 --> GLD

    classDef app fill:#cce5ff,stroke:#007bff,color:#000
    classDef db fill:#d4edda,stroke:#28a745,color:#000
    classDef bad fill:#f8d7da,stroke:#c82333,color:#000
    classDef src fill:#fff3cd,stroke:#d39e00,color:#000
    class DAG,J1,J2,J3 app
    class LND,BRZ,SLV,GLD db
    class QRN bad
    class FTP src
```

### Що відбувається з кожним рядком у bronze → silver

```mermaid
flowchart TD
    subgraph BIO["athlete_bio - обробляється першою"]
        A["рядок bronze"] --> A1["raw = копія рядка;<br/>athlete_id, height, weight → число (try_cast)"]
        A1 --> A2["clean_text для текстових колонок;<br/>стать, країна → єдиний формат"]
        A2 --> A3{"athlete_id є<br/>і більше 0?"}
        A3 -- "ні" --> QB
        A3 -- "так" --> A4{"дубль?<br/>точна копія рядка /<br/>інша версія athlete_id"}
        A4 -- "так" --> QB
        A4 -- "ні" --> A5{"зріст, вага, стать,<br/>країна коректні?"}
        A5 -- "ні" --> QB[("quarantine/athlete_bio<br/>raw + quality_reason")]
        A5 -- "так" --> SB[("silver/athlete_bio")]
    end

    subgraph EV["athlete_event_results"]
        E["рядок bronze"] --> E1["raw = копія рядка;<br/>result_id, athlete_id, edition_id → число"]
        E1 --> E2["clean_text для текстових колонок;<br/>порожня медаль → No medal"]
        E2 --> E3{"правила події<br/>(ключі, sport, medal)"}
        E3 -- "порушено" --> QE
        E3 -- "OK" --> E4{"дані атлета"}
        E4 -- "атлета немає /<br/>його відхилено" --> QE
        E4 -- "OK" --> E5{"виступ result_id|athlete_id<br/>уже прийнято вище у файлі?"}
        E5 -- "так: duplicate" --> QE[("quarantine/athlete_event_results<br/>raw + quality_reason")]
        E5 -- "ні" --> SE[("silver/athlete_event_results")]
    end

    SB -. "атлет прийнятий" .-> E4
    QB -. "атлет відхилений" .-> E4

    classDef bad fill:#f8d7da,stroke:#c82333,color:#000
    classDef good fill:#d4edda,stroke:#28a745,color:#000
    class QB,QE bad
    class SB,SE good
```

`athlete_bio` обробляється першою: перевірка подій використовує її результат
(атлет не знайдений / дані атлета відхилено), як і в частині 1.

### Правила очищення та перевірки якості

Правила ті самі, що в частині 1 ([правила частини 1](#правила-очищення-та-перевірки-якості)), з тими самими межами
(зріст 100-250 см, вага 20-250 кг). Код - у [lake_quality.py](part2_batch/lake_quality.py): контейнер Airflow
бачить лише папку `part2_batch/`.

**Функція `clean_text`.** Функція із завдання, обгорнута в Spark UDF:

```python
re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))
```

Вона лишає лише латинські літери, цифри та символи `, . \ " '`, усе інше видаляє:

| Було | Стало |
|---|---|
| `Art Competitions` | `ArtCompetitions` |
| `Jiří Novák` | `JiNovk` |
| `No medal` | `Nomedal` (далі нормалізація повертає `No medal`) |

Тому в gold назви видів спорту без пробілів (`ArtisticGymnastics`), а імена й назви країн у silver - без
пробілів і без літер з діакритикою. Ці колонки не впливають на групи, крім `sport`, де всі назви змінюються
однаково, тож кількість груп та сама, що в частині 1.

Два уточнення до функції:

| Що | Чому |
|---|---|
| NULL лишається NULL | `str(None)` дає текст `"None"`, і пропуск виглядав би як заповнене значення |
| числові колонки (`athlete_id`, `result_id`, `edition_id`, `height`, `weight`) приводяться до числа **до** `clean_text`, тому вона їх не обробляє | у bronze усі колонки текстові, але `clean_text` видаляє дефіс: діапазон ваги `"58-60"` став би числом `5860`, а `"6-8"` - правдоподібними 68 кг. Після `try_cast` такий рядок отримує NULL і йде в карантин з причиною `weight_not_numeric` |

Якщо після `clean_text` від значення нічого не лишилось (рядок з пробілів), воно стає NULL.

**Валідація.** Причини ті самі, що в частині 1 (крім `broken_json` - у CSV немає JSON), плюс нова
`duplicate_row` - див. [Дедуплікація](#дедуплікація).

### Дедуплікація

| Таблиця | Що вважається дублем | Що лишається |
|---|---|---|
| `athlete_bio` | точна копія рядка (`duplicate_row`); різні версії одного `athlete_id` (`duplicate_athlete_id`) | перша копія; для різних версій - жодна |
| `athlete_event_results` | повтор ключа виступу `result_id\|athlete_id` серед подій, що пройшли всі інші перевірки; точна копія рядка - окремий випадок | перша у файлі (найменший `source_row`) |

Порядок перевірок для подій як у частині 1: правила події → дані атлета → дубль. Тому `duplicate`
означає «повтор уже прийнятого виступу». У джерелі 1 711 повторів ключа (1 208 з них - точні копії рядків),
але більшість належить атлетам, чиї дані відхилено, і відкидається раніше з причиною `athlete_bio_rejected`;
як `duplicate` лишається 50.

`source_row` потрібна, щоб «перша версія» щоразу була та сама: у 413 ключів версії відрізняються
(країна виступу, місце, у 33 - медаль). Spark не гарантує порядок рядків при читанні parquet,
тому номер рядка фіксується ще в bronze.

### Колонки шарів

<details>
<summary><b>bronze/athlete_bio</b>, <b>bronze/athlete_event_results</b></summary>

Колонки джерела без змін (усі - `string`) + `source_row` (`bigint`, зростає в порядку рядків файлу; значення не підряд).
Опис колонок джерела - у [частині 1](#таблиці-mysql).

</details>

<details>
<summary><b>silver/athlete_bio</b></summary>

| Колонка | Тип | Опис |
|---|---|---|
| `athlete_id` | bigint | ідентифікатор атлета |
| `height`, `weight` | double | зріст (см) і вага (кг), у межах 100-250 і 20-250 |
| `sex` | string | `Male` / `Female` |
| `country_noc` | string | код країни атлета, 3 великі літери |
| `name`, `born`, `country`, `description`, `special_notes` | string | після `clean_text` |

</details>

<details>
<summary><b>silver/athlete_event_results</b></summary>

| Колонка | Тип | Опис |
|---|---|---|
| `result_id`, `athlete_id`, `edition_id` | bigint | ідентифікатори змагання, атлета, Олімпіади |
| `sport` | string | вид спорту після `clean_text` |
| `medal` | string | `Gold` / `Silver` / `Bronze` / `No medal` |
| `country_noc` | string | країна виступу (у gold не використовується) |
| `edition`, `event`, `athlete`, `pos`, `isTeamSport` | string | після `clean_text` |

</details>

<details>
<summary><b>quarantine/{table}</b></summary>

Усі колонки bronze (вихідні значення, текст, включно з `source_row`) + `quality_reason` - причина відхилення.

</details>

<details>
<summary><b>gold/avg_stats</b></summary>

| Колонка | Тип | Опис |
|---|---|---|
| `sport` | string | вид спорту (з подій) |
| `medal` | string | `Gold` / `Silver` / `Bronze` / `No medal` (з подій) |
| `sex`, `country_noc` | string | стать і країна атлета (з `athlete_bio`) |
| `avg_weight`, `avg_height` | double | середні вага (кг) і зріст (см) |
| `timestamp` | timestamp | час виконання job |

</details>

Країна атлета береться з `athlete_bio`: колонка `country_noc` з подій (за яку збірну виступав) перед join прибирається,
щоб після нього не було двох колонок з однаковою назвою. Середнє рахується по виступах, як і в частині 1:
атлет з трьома стартами в групі входить у середнє тричі.

### Результати та скриншоти

| Шар | `athlete_bio` | `athlete_event_results` |
|---|---|---|
| landing / bronze | 155 861 | 316 834 |
| silver | 104 154 | 226 839 |
| quarantine | 51 707: `height_missing` 50 749, `weight_not_numeric` 958 | 89 995: `athlete_bio_rejected` 89 938, `duplicate` 50, `athlete_not_found` 7 |
| gold | **10 905 груп** | |

Причини відхилення ті самі, що в частині 1; що вони означають - [там](#4-причини-відхилення).

#### 1. Лог задачі landing_to_bronze

Лог задачі `landing_to_bronze` в Airflow: повідомлення про завантаження файлу з FTP, кількість рядків
і вивід `df.show()` таблиці bronze. Зліва в кожному рядку - час запису в лог. Значення ще як у джерелі:
з пробілами, `NULL` там, де в CSV порожньо.

![Airflow - лог landing_to_bronze](img/p2_01_bronze_log.png)

#### 2. Лог задачі bronze_to_silver

Лог задачі `bronze_to_silver`: кінець таблиці `silver/athlete_bio` (`height` і `weight` - вже числа)
і вивід `df.show()` таблиці `silver/athlete_event_results`. Текстові колонки вже після `clean_text` (без пробілів:
`1976SummerOlympics`, `500metres,Men`), `medal` - `No medal` замість порожнього. Кількість прийнятих рядків
і причини відхилення ця задача друкує в лозі вище; підсумок - у таблиці вище.

![Airflow - лог bronze_to_silver](img/p2_02_silver_log.png)

#### 3. Лог задачі silver_to_gold

Лог задачі `silver_to_gold`: кількість груп і вивід `df.show()` таблиці `gold/avg_stats` - група
(`sport`, `medal`, `sex`, `country_noc`), середні `avg_weight`, `avg_height` і час виконання `timestamp`.
`timestamp` записано в UTC (`23:00`), а лог Airflow показує місцевий час UTC+2 (`01:00`) - це той самий момент.

![Airflow - лог silver_to_gold](img/p2_03_gold_log.png)

#### 4. Граф DAG

Вкладка Graph для DAG `fp_batch_datalake` після запуску: три задачі виконані успішно (зелені)
і з'єднані в порядку виконання.

![Airflow - граф DAG fp_batch_datalake](img/p2_04_dag_graph.png)

### Обмеження

| Обмеження | Наслідок |
|---|---|
| `clean_text` видаляє пробіли та літери з діакритикою | у silver і gold назви склеєні (`ArtCompetitions`), імена спотворені (`JiNovk`); для розрахунку це не важливо, для показу людям - так |
| Spark працює в режимі `local[*]` усередині контейнера Airflow | для цих обсягів (~85 MB) достатньо; для великих даних job треба відправляти на окремий Spark-кластер: змінюється `spark_default`, а data lake треба перенести у спільне сховище (S3, HDFS) |
| кожен запуск обробляє все заново (`overwrite`) | просто й без дублів, але час росте разом з даними; інкрементна обробка не потрібна для цих даних |
| порядок «першої версії» береться з порядку рядків у файлі | якщо джерело перешикує рядки, серед 413 конфліктних дублів може лишитися інша версія |
| `athlete_bio` і `athlete_event_results` у silver залежать одна від одної | події перевіряються за результатом перевірки атлетів, тому обидві таблиці обробляються в одній job |
