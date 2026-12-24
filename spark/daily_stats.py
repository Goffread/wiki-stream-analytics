"""Дневной batch: архив Parquet в S3 -> удаление дублей -> итоги по вики за день -> ClickHouse.

Запуск (день в UTC; без аргумента — вчера):
    docker compose run --rm spark 2026-12-23

Повторный запуск за тот же день безопасен: партиция дня в ClickHouse перезаписывается.
"""

import argparse
import logging
import os
from datetime import date, datetime, timedelta, timezone

import clickhouse_connect
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger("daily_stats")

TABLE = "wiki.daily_wiki_stats"
COLUMNS = [
    "day",
    "wiki",
    "events",
    "edits",
    "new_pages",
    "bot_events",
    "human_events",
    "users",
    "loaded_at",
]


def parse_args() -> date:
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    parser = argparse.ArgumentParser(description="Итоги правок Википедии за день (UTC)")
    parser.add_argument("day", nargs="?", type=date.fromisoformat, default=yesterday)
    return parser.parse_args().day


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("wiki-daily-stats")
        .config("spark.sql.session.timeZone", "UTC")  # to_date() и даты — в UTC, как в ClickHouse
        # Данных мало: 4 части после группировки (= потокам local[4]) вместо 200 по умолчанию.
        .config("spark.sql.shuffle.partitions", "4")
        # s3a — клиент Hadoop для S3. SeaweedFS: без HTTPS и адрес вида http://host/bucket/key.
        .config("spark.hadoop.fs.s3a.endpoint", "http://" + os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .getOrCreate()
    )


def read_day(spark: SparkSession, day: date) -> DataFrame:
    root = f"s3a://{os.environ.get('S3_BUCKET', 'wiki-archive')}/{os.environ.get('ARCHIVE_PREFIX', 'recentchange')}/"
    # Папки dt=... (Kafka-время первого события файла) Spark превращает в колонку dt.
    # Событие дня D может лежать в файле, начатом в D-1 (файл до 10 минут) или в D+1
    # (попало в Kafka после полуночи), поэтому читаем три дня и фильтруем по event_time.
    return (
        spark.read.parquet(root)
        .where(F.col("dt").between(F.lit(day - timedelta(days=1)), F.lit(day + timedelta(days=1))))
        .where(F.to_date("event_time") == F.lit(day))
        # Нужные поля достаём из JSON ДО удаления дублей: dropDuplicates пересылает строки
        # между частями (shuffle), и без этого он гонял бы весь raw (~1.3 КБ на событие).
        # Замер (heap 1g, лимит 1.5 ГиБ): пик 1.44 ГиБ с raw, 1.2 ГиБ без.
        .select(
            "meta_id",
            "wiki",
            F.get_json_object("raw", "$.type").alias("type"),
            F.coalesce(F.get_json_object("raw", "$.bot").cast("boolean"), F.lit(False)).alias(
                "bot"
            ),
            F.get_json_object("raw", "$.user").alias("user"),
        )
        # Википедия иногда присылает одно событие дважды; at-least-once архива — тоже.
        .dropDuplicates(["meta_id"])
    )


def daily_stats(events: DataFrame) -> DataFrame:
    bot = F.col("bot")
    return events.groupBy("wiki").agg(
        F.count("*").alias("events"),
        F.sum((F.col("type") == "edit").cast("long")).alias("edits"),
        F.sum((F.col("type") == "new").cast("long")).alias("new_pages"),
        F.sum(bot.cast("long")).alias("bot_events"),
        F.sum((~bot).cast("long")).alias("human_events"),
        F.countDistinct("user").alias("users"),
    )


def write_clickhouse(day: date, rows: list) -> None:
    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
    )
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0)
    data = [
        [
            day,
            r["wiki"],
            r["events"],
            r["edits"],
            r["new_pages"],
            r["bot_events"],
            r["human_events"],
            r["users"],
            loaded_at,
        ]
        for r in rows
    ]
    # Сначала удалить день, потом вставить: повторный запуск не создаёт дублей.
    # Не атомарно: упадёт вставка — дня не будет до перезапуска (лучше, чем половина дня).
    client.command(f"ALTER TABLE {TABLE} DROP PARTITION '{day.isoformat()}'")
    client.insert(TABLE, data, column_names=COLUMNS)

    # Сверка с потоком: сколько уникальных событий за день видит ClickHouse из Kafka.
    stream = client.query(
        "SELECT uniqExact(meta_id) FROM wiki.events WHERE toDate(event_time) = {d:Date}",
        parameters={"d": day},
    ).result_rows[0][0]
    archive = sum(r["events"] for r in rows)
    log.info(
        "Сверка %s: архив=%d поток(ClickHouse)=%d разница=%d",
        day,
        archive,
        stream,
        archive - stream,
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    day = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")  # без этого INFO-логи Spark заглушают наши строки
    try:
        rows = daily_stats(read_day(spark, day)).collect()  # итоги маленькие: сотни строк
    finally:
        spark.stop()

    if not rows:
        # Пустой день — почти наверняка сбой (архив не писался), а не «правок не было».
        # Падаем с ошибкой и НЕ трогаем ClickHouse, чтобы не стереть прошлую загрузку.
        raise SystemExit(f"Нет событий за {day} в архиве — проверьте archiver")

    write_clickhouse(day, rows)
    log.info(
        "Готово %s: вики=%d событий=%d",
        day,
        len(rows),
        sum(r["events"] for r in rows),
    )


if __name__ == "__main__":
    main()
