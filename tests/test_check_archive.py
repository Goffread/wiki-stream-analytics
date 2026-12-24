from datetime import UTC, datetime

from archiver.check_archive import FileRange, find_problems

DAY_END = datetime(2026, 12, 24, tzinfo=UTC)
AFTER = datetime(2026, 12, 24, 0, 5, tzinfo=UTC)  # archiver уже за полуночью
BEFORE = datetime(2026, 12, 23, 23, 55, tzinfo=UTC)  # ещё не дошёл


def f(partition: int, first: int, last: int, ts: datetime = AFTER) -> FileRange:
    return FileRange(
        key=f"p{partition}-o{first}",
        partition=partition,
        first=first,
        last=last,
        rows=last - first + 1,
        max_kafka_ts=ts,
    )


def test_contiguous_files_ok() -> None:
    files = [f(0, 0, 99), f(0, 100, 199), f(1, 5, 50)]
    assert find_problems(files, partitions=2, day_end=DAY_END) == []


def test_unsorted_input_ok() -> None:
    # Файлы из S3 приходят в любом порядке: функция сортирует сама.
    assert find_problems([f(0, 100, 199), f(0, 0, 99)], partitions=1, day_end=DAY_END) == []


def test_hole_reported_with_size() -> None:
    problems = find_problems([f(0, 0, 99), f(0, 108, 199)], partitions=1, day_end=DAY_END)
    assert len(problems) == 1
    assert "дыра offset 100..107 (8 событий)" in problems[0]


def test_overlap_is_not_a_problem() -> None:
    # Повтор — не потеря: дубли удалит Spark по meta_id.
    assert find_problems([f(0, 0, 99), f(0, 50, 199)], partitions=1, day_end=DAY_END) == []


def test_missing_partition_reported() -> None:
    problems = find_problems([f(0, 0, 99)], partitions=2, day_end=DAY_END)
    assert problems == ["p1: нет ни одного файла в окне"]


def test_day_not_finished_reported() -> None:
    files = [f(0, 0, 99, ts=BEFORE), f(1, 0, 99)]
    problems = find_problems(files, partitions=2, day_end=DAY_END)
    assert len(problems) == 1
    assert problems[0].startswith("p0: архив обрывается")
