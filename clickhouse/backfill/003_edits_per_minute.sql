-- Разовая догрузка: MV обрабатывает только новые вставки, а события,
-- пришедшие до создания MV, нужно перенести вручную.
-- Повторный запуск безопасен: uniqExact по meta_id не посчитает id дважды.

INSERT INTO wiki.edits_per_minute
SELECT
    toStartOfMinute(event_time) AS minute,
    wiki,
    type,
    bot,
    uniqExactState(meta_id)     AS events
FROM wiki.events
GROUP BY minute, wiki, type, bot;
