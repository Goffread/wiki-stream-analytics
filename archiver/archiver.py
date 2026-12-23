"""Архиватор: Kafka -> Parquet-файлы в S3 (SeaweedFS).

Гарантии:
- at-least-once: offset коммитится только ПОСЛЕ успешной записи файла;
- без дублей файлов: ключ объекта строится из (раздел, первый offset), поэтому
  после падения и повторного чтения тот же кусок перезаписывает тот же объект;
- дубли событий от самой Википедии остаются -> dropDuplicates(meta_id) в Spark.

Ошибка записи в S3 не обрабатывается повтором внутри процесса: процесс падает,
Docker перезапускает его (restart: unless-stopped), чтение идёт с последнего
закоммиченного offset. Это проще и надёжнее ручных повторов ("crash-only").
"""

import json
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition

log = logging.getLogger("archiver")

SCHEMA = pa.schema(
    [
        ("meta_id", pa.string()),
        ("event_time", pa.timestamp("ms", tz="UTC")),
        ("wiki", pa.string()),
        ("kafka_partition", pa.int32()),
        ("kafka_offset", pa.int64()),
        ("kafka_timestamp", pa.timestamp("ms", tz="UTC")),
        ("raw", pa.string()),  # исходное событие целиком: архив — источник правды
    ]
)


@dataclass
class Record:
    offset: int
    kafka_ts_ms: int
    raw: str


@dataclass
class PartitionBuffer:
    """События одного раздела Kafka, ещё не записанные в файл."""

    partition: int
    records: list[Record] = field(default_factory=list)
    started_at: float = 0.0  # time.monotonic() первого события в буфере

    def add(self, record: Record, now: float) -> None:
        if not self.records:
            self.started_at = now
        self.records.append(record)

    def should_flush(self, now: float, max_events: int, max_seconds: float) -> bool:
        if not self.records:
            return False
        return len(self.records) >= max_events or now - self.started_at >= max_seconds

    def clear(self) -> None:
        self.records = []
        self.started_at = 0.0


def message_to_record(msg: Message) -> tuple[int, Record] | None:
    """Сообщение Kafka -> (раздел, Record). None — если брать нечего.

    Без этой проверки пустое сообщение (value=None, "tombstone") роняло бы процесс,
    Docker перезапускал бы его, и он падал бы на том же offset снова: вечный цикл.
    """
    partition, offset, value = msg.partition(), msg.offset(), msg.value()
    if partition is None or offset is None or value is None:
        return None
    _, ts_ms = msg.timestamp()
    # errors="replace": байты не в UTF-8 тоже не должны ронять процесс по кругу.
    return partition, Record(offset, ts_ms, value.decode("utf-8", errors="replace"))


def object_key(prefix: str, partition: int, first_offset: int, first_ts_ms: int) -> str:
    """Детерминированный ключ: одно и то же начало куска -> один и тот же объект.

    Каталог dt=/hour= — по времени записи первого сообщения в Kafka (оно хранится в
    Kafka вместе с offset, поэтому при повторном чтении получится тот же путь).
    """
    ts = datetime.fromtimestamp(first_ts_ms / 1000, tz=UTC)
    return (
        f"{prefix}/dt={ts:%Y-%m-%d}/hour={ts:%H}/"
        f"part-p{partition}-o{first_offset:012d}.parquet"  # нули слева: сортировка по имени
    )


def extract_fields(raw: str) -> tuple[str | None, datetime | None, str | None]:
    """meta.id, meta.dt, wiki из JSON. Битое событие не теряем: поля будут None."""
    try:
        event = json.loads(raw)
        meta = event.get("meta") or {}
        dt = meta.get("dt")
        event_time = datetime.fromisoformat(dt) if dt else None
        return meta.get("id"), event_time, event.get("wiki")
    except (ValueError, TypeError, AttributeError):
        return None, None, None


def build_table(partition: int, records: list[Record]) -> pa.Table:
    meta_ids, event_times, wikis = [], [], []
    for r in records:
        meta_id, event_time, wiki = extract_fields(r.raw)
        meta_ids.append(meta_id)
        event_times.append(event_time)
        wikis.append(wiki)
    return pa.table(
        {
            "meta_id": meta_ids,
            "event_time": event_times,
            "wiki": wikis,
            "kafka_partition": [partition] * len(records),
            "kafka_offset": [r.offset for r in records],
            "kafka_timestamp": [
                datetime.fromtimestamp(r.kafka_ts_ms / 1000, tz=UTC) for r in records
            ],
            "raw": [r.raw for r in records],
        },
        schema=SCHEMA,
    )


def write_parquet(fs: pafs.FileSystem, path: str, table: pa.Table) -> None:
    pq.write_table(table, path, filesystem=fs, compression="zstd")


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Не задана переменная окружения {name}")
    return value


class Archiver:
    def __init__(self) -> None:
        self.topic = os.environ.get("KAFKA_TOPIC", "wiki.recentchange")
        self.bucket = os.environ.get("S3_BUCKET", "wiki-archive")
        self.prefix = os.environ.get("ARCHIVE_PREFIX", "recentchange")
        self.max_events = int(os.environ.get("FLUSH_MAX_EVENTS", "10000"))
        self.max_seconds = float(os.environ.get("FLUSH_MAX_SECONDS", "600"))

        self.fs = pafs.S3FileSystem(
            access_key=required_env("S3_ACCESS_KEY"),
            secret_key=required_env("S3_SECRET_KEY"),
            endpoint_override=required_env("S3_ENDPOINT"),
            scheme="http",
            region="us-east-1",  # SeaweedFS регион не проверяет, но клиенту он нужен
            allow_bucket_creation=True,
        )
        self.consumer = Consumer(
            {
                "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
                # Своя группа: читаем весь топик независимо от ClickHouse.
                "group.id": os.environ.get("KAFKA_GROUP_ID", "wiki_archiver"),
                "enable.auto.commit": False,  # коммитим сами, только после записи файла
                "auto.offset.reset": "earliest",  # первый запуск: всё, что есть в Kafka
                # Очередь предзагрузки клиента (по умолчанию 64 МБ). При чтении истории она
                # заполнялась целиком: пик 361 МиБ при лимите 384m. Буферам хватает и 16 МБ.
                "queued.max.messages.kbytes": 16384,
            }
        )
        self.buffers: dict[int, PartitionBuffer] = {}
        self.files_written = 0
        self.events_written = 0
        self.skipped = 0

    def ensure_bucket(self) -> None:
        info = self.fs.get_file_info(self.bucket)
        if info.type == pafs.FileType.NotFound:
            self.fs.create_dir(self.bucket)
            log.info("Создан bucket %s", self.bucket)

    def flush(self, buf: PartitionBuffer) -> None:
        first, last = buf.records[0], buf.records[-1]
        key = object_key(self.prefix, buf.partition, first.offset, first.kafka_ts_ms)
        write_parquet(self.fs, f"{self.bucket}/{key}", build_table(buf.partition, buf.records))
        # Сначала файл, потом offset. Упали между ними -> перечитаем и перезапишем тот же ключ.
        self.consumer.commit(
            offsets=[TopicPartition(self.topic, buf.partition, last.offset + 1)],
            asynchronous=False,
        )
        self.files_written += 1
        self.events_written += len(buf.records)
        log.info(
            "Записан %s: %d событий, offsets %d..%d",
            key,
            len(buf.records),
            first.offset,
            last.offset,
        )
        buf.clear()

    def run(self) -> None:
        self.ensure_bucket()
        self.consumer.subscribe([self.topic])
        log.info("Читаем %s, пишем в s3://%s/%s", self.topic, self.bucket, self.prefix)
        last_stats = time.monotonic()
        try:
            while True:
                msg = self.consumer.poll(1.0)
                now = time.monotonic()
                if msg is not None:
                    err = msg.error()
                    if err is not None:
                        if err.fatal():
                            raise KafkaException(err)
                        log.warning("Kafka: %s", err)  # временные ошибки клиент повторит сам
                    else:
                        parsed = message_to_record(msg)
                        if parsed is None:
                            self.skipped += 1
                            log.warning(
                                "Пропущено пустое сообщение p=%s offset=%s",
                                msg.partition(),
                                msg.offset(),
                            )
                        else:
                            p, record = parsed
                            buf = self.buffers.setdefault(p, PartitionBuffer(p))
                            buf.add(record, now)
                for buf in self.buffers.values():
                    if buf.should_flush(now, self.max_events, self.max_seconds):
                        self.flush(buf)
                if now - last_stats >= 60:
                    pending = {p: len(b.records) for p, b in self.buffers.items()}
                    log.info(
                        "files=%d events=%d skipped=%d в буферах=%s",
                        self.files_written,
                        self.events_written,
                        self.skipped,
                        pending,
                    )
                    last_stats = now
        except KeyboardInterrupt:
            log.info("Остановка: дописываем буферы")
            for buf in self.buffers.values():
                if buf.records:
                    self.flush(buf)
        finally:
            self.consumer.close()
            log.info(
                "Итог: files=%d events=%d skipped=%d",
                self.files_written,
                self.events_written,
                self.skipped,
            )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    Archiver().run()


if __name__ == "__main__":
    main()
