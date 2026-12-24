"""Дневной batch: проверка архива -> итоги Spark за день -> сверка с потоком.

Каждая задача — отдельный контейнер со своим образом (кроме сверки): Airflow только
запускает их через Docker socket и смотрит на код завершения. Зависимости Spark (Java,
Python 3.10) и archiver (pyarrow) не смешиваются с зависимостями Airflow.

Перезапуск за любой день: Trigger DAG -> параметр day (YYYY-MM-DD). Безопасен:
Spark перезаписывает партицию дня в ClickHouse.
"""

import os
from datetime import datetime, timedelta

import requests
from airflow.exceptions import AirflowFailException
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param, task
from airflow.timetables.interval import CronDataIntervalTimetable

# Какой день считать. По расписанию — начало интервала: запуск 25-го в 00:30 считает 24-е.
# Ручной запуск с параметром day — этот день.
DAY = "{{ params.day or data_interval_start | ds }}"

S3 = {
    "S3_ENDPOINT": "seaweedfs:8333",
    "S3_BUCKET": "wiki-archive",
    "ARCHIVE_PREFIX": "recentchange",
}
# private_environment не показывается в интерфейсе Airflow и в логах.
S3_SECRETS = {
    "S3_ACCESS_KEY": os.environ.get("S3_ACCESS_KEY", ""),
    "S3_SECRET_KEY": os.environ.get("S3_SECRET_KEY", ""),
}
CLICKHOUSE_SECRETS = {
    "CLICKHOUSE_USER": os.environ.get("CLICKHOUSE_USER", ""),
    "CLICKHOUSE_PASSWORD": os.environ.get("CLICKHOUSE_PASSWORD", ""),
}
DOCKER = {
    # Контейнер задачи подключается к сети стенда: там доступны seaweedfs и clickhouse.
    "network_mode": os.environ.get("WIKI_DOCKER_NETWORK", "wiki-stream_default"),
    # Логи контейнера Airflow уже сохранил в лог задачи; сам контейнер не нужен.
    "auto_remove": "force",
    # Иначе оператор монтирует временную папку из контейнера Airflow, а на хосте её нет.
    "mount_tmp_dir": False,
}

with DAG(
    dag_id="wiki_daily_stats",
    description="Архив S3 -> Spark -> ClickHouse daily_wiki_stats, с проверками",
    # Интервал 00:30–00:30 UTC: к 00:30 archiver (файл раз в ≤10 мин) уже дописал вчерашний день.
    schedule=CronDataIntervalTimetable("30 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 20),
    catchup=False,  # не догонять пропущенные дни при включении; старые дни — вручную
    max_active_runs=1,  # два Spark одновременно — 5 ГБ памяти и спор за одну партицию
    params={"day": Param(None, type=["null", "string"], format="date", description="День UTC")},
    default_args={
        "retries": 1,
        # Частая причина падения проверки — archiver ещё не дописал день; через 15 минут допишет.
        "retry_delay": timedelta(minutes=15),
    },
    tags=["wiki", "batch"],
) as dag:
    check_archive = DockerOperator(
        task_id="check_archive",
        image="wiki-stream-archiver:local",
        command=["python", "-m", "archiver.check_archive", DAY],
        environment=S3,
        private_environment=S3_SECRETS,
        mem_limit="256m",
        **DOCKER,
    )

    daily_stats = DockerOperator(
        task_id="daily_stats",
        image="wiki-stream-spark:local",
        command=[DAY],  # ENTRYPOINT образа — spark-submit daily_stats.py, сюда только день
        environment={**S3, "CLICKHOUSE_HOST": "clickhouse"},
        private_environment={**S3_SECRETS, **CLICKHOUSE_SECRETS},
        mem_limit="2560m",
        **DOCKER,
    )

    @task
    def verify(day: str) -> None:
        """Итог Spark (архив) должен совпасть с числом уникальных событий потока за день."""
        query = """
            SELECT
                (SELECT sum(events) FROM wiki.daily_wiki_stats WHERE day = {d:Date}),
                (SELECT uniqExact(meta_id) FROM wiki.events WHERE toDate(event_time) = {d:Date})
            FORMAT TSV
        """
        response = requests.post(
            "http://clickhouse:8123/",
            params={"param_d": day},  # {d:Date} подставляет сам ClickHouse: без склейки строк
            data=query,
            auth=(CLICKHOUSE_SECRETS["CLICKHOUSE_USER"], CLICKHOUSE_SECRETS["CLICKHOUSE_PASSWORD"]),
            timeout=60,
        )
        response.raise_for_status()  # ClickHouse недоступен -> ошибка, Airflow повторит
        archive, stream = (int(x) for x in response.text.split())
        print(f"Сверка {day}: архив={archive} поток={stream} разница={archive - stream}")
        if archive != stream:
            # Повтор не поможет: данные уже такие. Airflow не будет ретраить.
            raise AirflowFailException(
                f"Архив и поток за {day} расходятся на {archive - stream} событий"
            )

    check_archive >> daily_stats >> verify(DAY)
