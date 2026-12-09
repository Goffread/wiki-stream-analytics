-- Слой агрегатов: правки по минутам для дашборда.
-- Дубли событий не завышают счёт: храним не число, а состояние uniqExact по meta_id
-- (по сути множество id). Два одинаковых id в множестве — один элемент.

CREATE TABLE IF NOT EXISTS wiki.edits_per_minute
(
    minute  DateTime('UTC'),
    wiki    LowCardinality(String),
    type    LowCardinality(String),
    bot     Bool,
    events  AggregateFunction(uniqExact, String)   -- промежуточное состояние, не число
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, wiki, type, bot);   -- строки с одинаковым ключом сливаются, состояния объединяются

-- Триггер на вставку в events (цепочка: Kafka -> events_raw -> events -> сюда).
CREATE MATERIALIZED VIEW IF NOT EXISTS wiki.mv_events_to_minute
TO wiki.edits_per_minute
AS
SELECT
    toStartOfMinute(event_time) AS minute,
    wiki,
    type,
    bot,
    uniqExactState(meta_id)     AS events
FROM wiki.events
GROUP BY minute, wiki, type, bot;
