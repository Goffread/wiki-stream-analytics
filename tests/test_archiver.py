import json
from datetime import UTC, datetime
from typing import cast

import pyarrow.fs as pafs
import pyarrow.parquet as pq
from confluent_kafka import Message

from archiver.archiver import (
    SCHEMA,
    PartitionBuffer,
    Record,
    build_table,
    extract_fields,
    message_to_record,
    object_key,
    write_parquet,
)


class FakeMessage:
    """Минимальная замена confluent_kafka.Message для тестов (без брокера)."""

    def __init__(self, value: bytes | None, partition: int | None = 1, offset: int | None = 7):
        self._value, self._partition, self._offset = value, partition, offset

    def value(self) -> bytes | None:
        return self._value

    def partition(self) -> int | None:
        return self._partition

    def offset(self) -> int | None:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return 1, TS_MS


# 2026-12-15 07:03:54.123 UTC в миллисекундах
TS_MS = int(datetime(2026, 12, 15, 7, 3, 54, 123000, tzinfo=UTC).timestamp() * 1000)


def event(meta_id: str, dt: str = "2026-12-15T07:03:50.000Z", wiki: str = "enwiki") -> str:
    return json.dumps({"meta": {"id": meta_id, "dt": dt}, "wiki": wiki})


def test_message_to_record_normal():
    parsed = message_to_record(cast(Message, FakeMessage(b'{"a": 1}')))
    assert parsed == (1, Record(7, TS_MS, '{"a": 1}'))


def test_message_to_record_tombstone_is_skipped_not_crash():
    # Иначе .decode на None -> падение -> рестарт -> снова тот же offset: вечный цикл.
    assert message_to_record(cast(Message, FakeMessage(None))) is None


def test_message_to_record_invalid_utf8_does_not_crash():
    parsed = message_to_record(cast(Message, FakeMessage(b"\xff\xfe ok")))
    assert parsed is not None
    assert parsed[1].raw.endswith(" ok")


def test_object_key_is_hive_style_and_zero_padded():
    key = object_key("recentchange", 2, 123, TS_MS)
    assert key == "recentchange/dt=2026-12-15/hour=07/part-p2-o000000000123.parquet"


def test_object_key_is_deterministic_for_same_start():
    # Повторное чтение того же куска после падения -> тот же объект (перезапись, не копия).
    assert object_key("r", 0, 500, TS_MS) == object_key("r", 0, 500, TS_MS)
    assert object_key("r", 0, 500, TS_MS) != object_key("r", 1, 500, TS_MS)


def test_object_key_uses_utc_not_local_time():
    late_evening_utc = int(datetime(2026, 12, 15, 23, 30, tzinfo=UTC).timestamp() * 1000)
    assert "/dt=2026-12-15/hour=23/" in object_key("r", 0, 1, late_evening_utc)


def test_extract_fields_valid_event():
    meta_id, event_time, wiki = extract_fields(event("abc"))
    assert meta_id == "abc"
    assert event_time == datetime(2026, 12, 15, 7, 3, 50, tzinfo=UTC)
    assert wiki == "enwiki"


def test_extract_fields_broken_json_is_kept_as_nulls():
    assert extract_fields("{not json") == (None, None, None)
    assert extract_fields("[1, 2]") == (None, None, None)  # JSON, но не объект


def test_buffer_flushes_by_count():
    buf = PartitionBuffer(0)
    buf.add(Record(1, TS_MS, "x"), now=100.0)
    assert not buf.should_flush(now=100.0, max_events=2, max_seconds=600)
    buf.add(Record(2, TS_MS, "y"), now=101.0)
    assert buf.should_flush(now=101.0, max_events=2, max_seconds=600)


def test_buffer_flushes_by_age_of_first_event():
    buf = PartitionBuffer(0)
    buf.add(Record(1, TS_MS, "x"), now=100.0)
    buf.add(Record(2, TS_MS, "y"), now=650.0)  # возраст считается от первого события
    assert not buf.should_flush(now=699.0, max_events=10_000, max_seconds=600)
    assert buf.should_flush(now=700.0, max_events=10_000, max_seconds=600)


def test_empty_buffer_never_flushes():
    assert not PartitionBuffer(0).should_flush(now=1e9, max_events=1, max_seconds=0)


def test_build_table_schema_and_values():
    records = [Record(10, TS_MS, event("a")), Record(11, TS_MS, "{broken")]
    table = build_table(1, records)
    assert table.schema == SCHEMA
    assert table.column("meta_id").to_pylist() == ["a", None]
    assert table.column("kafka_offset").to_pylist() == [10, 11]
    assert table.column("kafka_partition").to_pylist() == [1, 1]
    assert table.column("raw").to_pylist()[1] == "{broken"  # исходник сохранён


def test_rewrite_same_key_replaces_file(tmp_path):
    fs = pafs.LocalFileSystem()
    path = (tmp_path / "part.parquet").as_posix()
    write_parquet(fs, path, build_table(0, [Record(1, TS_MS, event("a"))]))
    write_parquet(
        fs, path, build_table(0, [Record(1, TS_MS, event("a")), Record(2, TS_MS, event("b"))])
    )
    assert pq.read_table(path).num_rows == 2  # перезапись, а не дописывание
