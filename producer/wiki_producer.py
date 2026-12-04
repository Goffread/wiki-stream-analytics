"""Producer: читает поток правок Wikimedia (SSE) и пишет события в Kafka.

Запуск из корня репозитория (переменные окружения из .env):
    set -a; source .env; set +a
    python -m producer.wiki_producer

Остановка: Ctrl+C (перед выходом дожидается подтверждения от Kafka).
"""

import json
import logging
import os
import sys
import time
from collections.abc import Iterator

import requests
from confluent_kafka import KafkaError, Message, Producer

from producer.sse import SseEvent, decode_lines, parse_sse

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
STATS_EVERY_SECONDS = 30
MAX_BACKOFF_SECONDS = 60

log = logging.getLogger("wiki_producer")


# ---------- Чистые функции: без сети, их проверяют тесты ----------


def is_canary(event: dict) -> bool:
    """Служебные проверочные события Wikimedia; по документации их надо отбрасывать."""
    return event.get("meta", {}).get("domain") == "canary"


def message_key(event: dict) -> bytes | None:
    """Ключ сообщения Kafka = домен вики (например, ru.wikipedia.org).

    Одинаковый ключ -> один раздел -> правки одной вики лежат по порядку.
    """
    domain = event.get("meta", {}).get("domain")
    return domain.encode("utf-8") if domain else None


# ---------- Счётчики для логов ----------


class Stats:
    def __init__(self) -> None:
        self.sent = 0  # отдано в Kafka-клиент
        self.delivered = 0  # брокер подтвердил запись
        self.failed = 0  # брокер не принял
        self.skipped = 0  # canary и не-message события
        self.invalid = 0  # data не JSON

    def __str__(self) -> str:
        return (
            f"sent={self.sent} delivered={self.delivered} failed={self.failed} "
            f"skipped={self.skipped} invalid={self.invalid}"
        )


stats = Stats()


def on_delivery(err: KafkaError | None, msg: Message) -> None:
    """Вызывается клиентом Kafka, когда брокер подтвердил запись или вернул ошибку."""
    if err is not None:
        stats.failed += 1
        log.error("Доставка не удалась: %s", err)
    else:
        stats.delivered += 1


# ---------- Работа с сетью ----------


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        log.error("Не задана переменная окружения %s (см. .env.example)", name)
        sys.exit(1)
    return value


def build_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            # Идемпотентный producer: при повторной отправке после сбоя сети
            # брокер не запишет дубль. Включает acks=all (ждать подтверждения записи).
            "enable.idempotence": True,
            # Копить сообщения до 100 мс и отправлять пачкой: меньше запросов к брокеру.
            "linger.ms": 100,
            # Сжатие пачки: JSON сжимается хорошо, меньше диска и сети.
            "compression.type": "zstd",
        }
    )


def send(producer: Producer, topic: str, sse_event: SseEvent) -> None:
    if sse_event.event != "message":
        stats.skipped += 1
        return

    try:
        event = json.loads(sse_event.data)
    except json.JSONDecodeError:
        stats.invalid += 1
        log.warning("Пропущено событие с некорректным JSON (id=%s)", sse_event.id)
        return

    if is_canary(event):
        stats.skipped += 1
        return

    # В Kafka кладём исходную строку без изменений (как raw-слой в прошлом проекте):
    # преобразования делаем дальше, и их всегда можно переделать.
    value = sse_event.data.encode("utf-8")
    while True:
        try:
            producer.produce(topic, key=message_key(event), value=value, on_delivery=on_delivery)
            break
        except BufferError:
            # Локальная очередь клиента заполнена (брокер не успевает или недоступен):
            # ждём, пока часть сообщений уйдёт, и пробуем снова.
            producer.poll(1)
    stats.sent += 1
    producer.poll(0)  # обработать пришедшие подтверждения (вызывает on_delivery)


def stream_lines(session: requests.Session, last_event_id: str | None) -> Iterator[bytes]:
    headers = {"Accept": "text/event-stream"}
    if last_event_id:
        # Продолжить с места обрыва, а не с текущего момента.
        headers["Last-Event-ID"] = last_event_id
    # timeout=(подключение, ожидание данных): если сервер молчит 60 с — считаем обрывом.
    response = session.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 60))
    response.raise_for_status()
    log.info("Подключились к потоку (resume=%s)", bool(last_event_id))
    # Без decode_unicode: получаем байты, декодирует decode_lines (см. причину там).
    return response.iter_lines()


def run() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    topic = os.environ.get("KAFKA_TOPIC", "wiki.recentchange")
    user_agent = required_env("WIKI_USER_AGENT")

    producer = build_producer(bootstrap)
    session = requests.Session()
    session.headers["User-Agent"] = user_agent

    last_event_id = None
    backoff = 1
    last_stats = time.monotonic()

    try:
        while True:  # цикл переподключений: сервер сам рвёт соединение раз в ~15 минут
            try:
                raw_lines = stream_lines(session, last_event_id)
                for sse_event in parse_sse(decode_lines(raw_lines)):
                    send(producer, topic, sse_event)
                    if sse_event.id:
                        last_event_id = sse_event.id
                    backoff = 1  # данные идут — сбрасываем паузу

                    if time.monotonic() - last_stats >= STATS_EVERY_SECONDS:
                        log.info("%s queue=%d", stats, len(producer))
                        last_stats = time.monotonic()
                log.warning("Сервер закрыл поток, переподключаемся")
            except requests.RequestException as exc:
                log.warning("Ошибка потока: %s. Повтор через %d с", exc, backoff)
                time.sleep(backoff)
                # Экспоненциальная пауза: 1, 2, 4, ... 60 с — не долбить сервер при сбое.
                backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
    except KeyboardInterrupt:
        log.info("Остановка по Ctrl+C")
    finally:
        # Дождаться подтверждения уже отправленных сообщений (не дольше 10 с).
        remaining = producer.flush(10)
        log.info("Итог: %s, не подтверждено при выходе: %d", stats, remaining)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    run()
