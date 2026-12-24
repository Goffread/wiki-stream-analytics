"""Проверка архива перед дневным Spark: можно ли доверять файлам за день.

Запуск (день в UTC):
    docker compose run --rm -T archiver python -m archiver.check_archive 2026-12-23

Две проверки по каждому разделу Kafka в окне D-1..D+1 (тем же окном читает Spark):
1. Нет дыр в offset'ах: следующий файл начинается ровно с (последний offset + 1).
   Дыра = события, которые были в Kafka, но не попали в архив (реальный случай описан в README).
2. Archiver уже прошёл конец дня: в разделе есть событие, записанное в Kafka после полуночи.
   Иначе хвост дня ещё лежит в буфере archiver (до 10 минут) и итоги Spark будут неполными.

Код завершения 1 при проблеме: Airflow помечает задачу красной и не запускает Spark.

Чего проверка НЕ видит: дыру на границе окна (последний файл до окна -> первый в окне),
например после долгого простоя. Её ловит сверка итогов Spark с потоком в ClickHouse.
"""

import argparse
import logging
import os
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from itertools import pairwise

import pyarrow.fs as pafs
import pyarrow.parquet as pq

from archiver.archiver import required_env

log = logging.getLogger("check_archive")

COLUMNS = ["kafka_partition", "kafka_offset", "kafka_timestamp"]


@dataclass(frozen=True)
class FileRange:
    """Что лежит в одном файле архива: раздел и диапазон offset'ов."""

    key: str
    partition: int
    first: int
    last: int
    rows: int
    max_kafka_ts: datetime


def find_problems(files: list[FileRange], partitions: int, day_end: datetime) -> list[str]:
    """Чистая функция (без S3), чтобы проверять её тестами."""
    problems = []
    for p in range(partitions):
        ranges = sorted((f for f in files if f.partition == p), key=lambda f: f.first)
        if not ranges:
            problems.append(f"p{p}: нет ни одного файла в окне")
            continue
        for prev, cur in pairwise(ranges):
            if cur.first > prev.last + 1:
                problems.append(
                    f"p{p}: дыра offset {prev.last + 1}..{cur.first - 1} "
                    f"({cur.first - prev.last - 1} событий) между {prev.key} и {cur.key}"
                )
            elif cur.first <= prev.last:
                # Не потеря: Spark всё равно удаляет дубли по meta_id. Но так быть не должно.
                log.warning("p%d: файлы перекрываются: %s и %s", p, prev.key, cur.key)
        newest = max(f.max_kafka_ts for f in ranges)
        if newest < day_end:
            problems.append(
                f"p{p}: архив обрывается на {newest:%Y-%m-%d %H:%M:%S} UTC, "
                f"а нужно событие после {day_end:%Y-%m-%d %H:%M} — archiver ещё не дописал "
                "день или стенд был выключен"
            )
    return problems


def list_files(fs: pafs.FileSystem, root: str, days: list[date]) -> list[FileRange]:
    files = []
    for d in days:
        selector = pafs.FileSelector(
            f"{root}/dt={d.isoformat()}", recursive=True, allow_not_found=True
        )
        for info in fs.get_file_info(selector):
            if info.type != pafs.FileType.File or not info.path.endswith(".parquet"):
                continue
            # Только 3 маленькие колонки, без raw: читать весь файл не нужно.
            table = pq.read_table(info.path, filesystem=fs, columns=COLUMNS)
            if table.num_rows == 0:
                continue
            # В обычные списки Python: в файле ≤10 тыс. строк, это быстро. pc.min/pc.max из
            # pyarrow.compute создаются при импорте, и статический анализ их не видит.
            offsets = table["kafka_offset"].to_pylist()
            files.append(
                FileRange(
                    key=info.path.removeprefix(root + "/"),
                    partition=table["kafka_partition"][0].as_py(),
                    first=min(offsets),
                    last=max(offsets),
                    rows=table.num_rows,
                    max_kafka_ts=max(table["kafka_timestamp"].to_pylist()),
                )
            )
    return files


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    parser = argparse.ArgumentParser(description="Проверка полноты архива за день (UTC)")
    parser.add_argument("day", type=date.fromisoformat)
    day = parser.parse_args().day

    fs = pafs.S3FileSystem(
        access_key=required_env("S3_ACCESS_KEY"),
        secret_key=required_env("S3_SECRET_KEY"),
        endpoint_override=required_env("S3_ENDPOINT"),
        scheme="http",
        region="us-east-1",
    )
    root = f"{os.environ.get('S3_BUCKET', 'wiki-archive')}/{os.environ.get('ARCHIVE_PREFIX', 'recentchange')}"
    partitions = int(os.environ.get("KAFKA_PARTITIONS", "3"))
    day_end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=UTC)

    files = list_files(fs, root, [day - timedelta(days=1), day, day + timedelta(days=1)])
    for p in range(partitions):
        mine = [f for f in files if f.partition == p]
        if mine:
            log.info(
                "p%d: файлов=%d событий=%d offsets %d..%d",
                p,
                len(mine),
                sum(f.rows for f in mine),
                min(f.first for f in mine),
                max(f.last for f in mine),
            )

    problems = find_problems(files, partitions, day_end)
    if problems:
        for problem in problems:
            log.error(problem)
        raise SystemExit(f"Архив за {day} неполный: проблем {len(problems)}")
    log.info("Архив за %s полный: файлов=%d, дыр нет", day, len(files))


if __name__ == "__main__":
    main()
