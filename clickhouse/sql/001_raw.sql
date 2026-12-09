-- Слой raw: сообщения из Kafka как есть.
-- Все объекты IF NOT EXISTS: повторный запуск ничего не ломает.

CREATE DATABASE IF NOT EXISTS wiki;

-- 1. Хранилище сырых событий (сюда идут запросы).
CREATE TABLE IF NOT EXISTS wiki.events_raw
(
    raw             String,                   -- JSON события целиком, без изменений
    kafka_key       String,                   -- ключ сообщения (домен вики)
    kafka_partition UInt16,                   -- откуда пришло: раздел...
    kafka_offset    UInt64,                   -- ...и offset (адрес сообщения в Kafka)
    ingested_at     DateTime DEFAULT now()    -- когда ClickHouse его записал
)
ENGINE = MergeTree
PARTITION BY toDate(ingested_at)              -- удаление старого целыми днями
ORDER BY (kafka_partition, kafka_offset)      -- по адресу в Kafka: удобно сверять с offset-ами
TTL ingested_at + INTERVAL 7 DAY;             -- сырьё храним неделю (диск ноутбука)

-- 2. Consumer: таблица-«труба» из Kafka. Данных на диске не хранит.
CREATE TABLE IF NOT EXISTS wiki.kafka_recentchange
(
    raw String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',        -- внутренний listener: ClickHouse в сети compose
    kafka_topic_list = 'wiki.recentchange',
    kafka_group_name = 'clickhouse_wiki',     -- consumer group: offset-ы хранятся в Kafka под этим именем
    kafka_format = 'JSONAsString',            -- всё сообщение целиком в одну колонку String
    kafka_num_consumers = 1;                  -- один consumer: экономим память

-- 3. Триггер: каждая пачка из Kafka -> вставка в events_raw.
--    _key, _partition, _offset — виртуальные колонки Kafka-таблицы (метаданные сообщения).
CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.mv_kafka_to_raw
TO wiki.events_raw
AS
SELECT
    raw,
    _key       AS kafka_key,
    _partition AS kafka_partition,
    _offset    AS kafka_offset
FROM wiki.kafka_recentchange;
