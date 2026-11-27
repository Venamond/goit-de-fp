-- Виконується автоматично при першому старті контейнера MySQL.
-- Завантажує CSV з input_data/ у базу olympic_dataset.

USE olympic_dataset;

-- Скрипт і коментарі в UTF-8 (без цього клієнт читає файл як latin1)
SET NAMES utf8mb4;

-- Зріст і вага навмисно текстові: у джерелі є порожні значення та діапазони ("58-60"),
-- їх фільтруємо вже в Spark (етап 2)
CREATE TABLE athlete_bio (
    athlete_id    INT          PRIMARY KEY COMMENT 'Ідентифікатор атлета - ключ для join з результатами змагань',
    name          VARCHAR(255) COMMENT 'Ім''я атлета',
    sex           VARCHAR(16)  COMMENT 'Стать: Male / Female',
    born          VARCHAR(64)  COMMENT 'Дата народження (текст як у джерелі)',
    height        VARCHAR(32)  COMMENT 'Зріст, см - ТЕКСТ як у джерелі: бувають порожні та нечислові значення',
    weight        VARCHAR(32)  COMMENT 'Вага, кг - ТЕКСТ як у джерелі: бувають порожні, діапазони "58-60", списки',
    country       VARCHAR(128) COMMENT 'Країна (назва)',
    country_noc   VARCHAR(8)   COMMENT 'Країна, код Національного олімпійського комітету (NOC)',
    description   TEXT         COMMENT 'Опис атлета',
    special_notes TEXT         COMMENT 'Додаткові примітки'
) COMMENT = 'Фізичні дані атлетів (джерело для етапів 1-2), завантажено з athlete_bio.csv';

CREATE TABLE athlete_event_results (
    edition      VARCHAR(64)  COMMENT 'Олімпіада, напр. "1908 Summer Olympics"',
    edition_id   INT          COMMENT 'Ідентифікатор Олімпіади',
    country_noc  VARCHAR(8)   COMMENT 'Країна, за яку виступав атлет у цьому змаганні (NOC)',
    sport        VARCHAR(64)  COMMENT 'Вид спорту',
    event        VARCHAR(255) COMMENT 'Дисципліна, напр. "100 metres, Men"',
    result_id    BIGINT       COMMENT 'Ідентифікатор змагання (дисципліна на конкретній Олімпіаді)',
    athlete      VARCHAR(255) COMMENT 'Ім''я атлета',
    athlete_id   INT          COMMENT 'Ідентифікатор атлета (зв''язок з athlete_bio)',
    pos          VARCHAR(32)  COMMENT 'Місце / статус (1, =3, DNS, DNF, ...)',
    medal        VARCHAR(16)  COMMENT 'Gold / Silver / Bronze; порожньо - без медалі',
    isTeamSport  VARCHAR(8)   COMMENT 'Командний вид: True / False'
) COMMENT = 'Результати змагань (джерело для етапу 3: пишуться в Kafka-топік), завантажено з athlete_event_results.csv';

-- ESCAPED BY '' - у текстах є зворотні слеші; IGNORE 1 LINES пропускає заголовок (разом з BOM)
LOAD DATA INFILE '/var/lib/mysql-files/athlete_bio.csv'
INTO TABLE athlete_bio
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY ''
LINES TERMINATED BY '\r\n'   -- цей файл збережено з Windows-переносами
IGNORE 1 LINES;

LOAD DATA INFILE '/var/lib/mysql-files/athlete_event_results.csv'
INTO TABLE athlete_event_results
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY ''
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(edition, @edition_id, country_noc, sport, event, @result_id, athlete, @athlete_id, pos, medal, isTeamSport)
SET edition_id = NULLIF(@edition_id, ''),
    result_id  = NULLIF(@result_id, ''),
    athlete_id = NULLIF(@athlete_id, '');
