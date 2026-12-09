-- Слой events: разобранные поля с типами + дедупликация по meta.id.

CREATE TABLE IF NOT EXISTS wiki.events
(
    meta_id       String,                     -- уникальный id события от Wikimedia
    event_time    DateTime64(3, 'UTC'),       -- meta.dt: когда событие произошло
    wiki          LowCardinality(String),     -- eswiki, ruwiki, ... (мало разных значений)
    domain        LowCardinality(String),     -- es.wikipedia.org
    type          LowCardinality(String),     -- edit, new, log, categorize
    namespace     Int32,                      -- 0 = статьи, остальные — служебные страницы
    title         String,
    user          String,
    bot           Bool,
    minor         Nullable(Bool),             -- есть только у edit
    length_old    Nullable(UInt32),           -- нет у новых страниц
    length_new    Nullable(UInt32),
    revision_new  Nullable(UInt64)
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(event_time)
-- Дедупликация идёт по ORDER BY. meta_id в конце: у дублей совпадают все три поля,
-- а запросы по вики и времени читают только нужный участок.
ORDER BY (wiki, event_time, meta_id);

-- Триггер на вставку в events_raw: разбираем JSON на колонки.
-- Срабатывает на вставки, которые делает mv_kafka_to_raw (цепочка MV).
CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.mv_raw_to_events
TO wiki.events
AS
SELECT
    JSONExtractString(raw, 'meta', 'id')                           AS meta_id,
    parseDateTime64BestEffort(JSONExtractString(raw, 'meta', 'dt'), 3, 'UTC') AS event_time,
    JSONExtractString(raw, 'wiki')                                 AS wiki,
    JSONExtractString(raw, 'meta', 'domain')                       AS domain,
    JSONExtractString(raw, 'type')                                 AS type,
    JSONExtractInt(raw, 'namespace')                               AS namespace,
    JSONExtractString(raw, 'title')                                AS title,
    JSONExtractString(raw, 'user')                                 AS user,
    JSONExtractBool(raw, 'bot')                                    AS bot,
    JSONExtract(raw, 'minor', 'Nullable(Bool)')                    AS minor,
    JSONExtract(raw, 'length', 'old', 'Nullable(UInt32)')          AS length_old,
    JSONExtract(raw, 'length', 'new', 'Nullable(UInt32)')          AS length_new,
    JSONExtract(raw, 'revision', 'new', 'Nullable(UInt64)')        AS revision_new
FROM wiki.events_raw;
