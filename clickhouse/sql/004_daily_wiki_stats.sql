-- Итоги за день по каждой вики. Заполняет batch-задача Spark из архива в S3.

CREATE TABLE IF NOT EXISTS wiki.daily_wiki_stats
(
    day           Date,
    wiki          LowCardinality(String),
    events        UInt64,                 -- уникальные события (после удаления дублей по meta_id)
    edits         UInt64,                 -- type = 'edit'
    new_pages     UInt64,                 -- type = 'new'
    bot_events    UInt64,
    human_events  UInt64,
    users         UInt64,                 -- разные авторы; не складывается между вики и днями
    loaded_at     DateTime('UTC')         -- когда загружено: видно, какой запуск записал строки
)
ENGINE = MergeTree
-- Одна партиция = один день: повторный запуск за день удаляет партицию и пишет заново
-- (идемпотентность без дублей). Таблица маленькая, тысячи строк в день.
PARTITION BY day
ORDER BY (day, wiki);
