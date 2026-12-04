"""Разбор потока Server-Sent Events (SSE).

Формат SSE: текст, событие = несколько строк "поле: значение", конец события = пустая строка.

    event: message
    id: [{"topic": ...}]
    data: {"meta": {...}, "title": ...}
    <пустая строка>

Строки, начинающиеся с ":", — комментарии (сервер шлёт их, например, ":ok").
"""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass


@dataclass
class SseEvent:
    event: str  # тип события: "message" (данные) или "error"
    id: str | None  # позиция в потоке; по ней можно продолжить после обрыва
    data: str  # содержимое, у Wikimedia это JSON-строка


def decode_lines(raw_lines: Iterable[bytes]) -> Iterator[str]:
    """Байтовые строки ответа -> текст UTF-8.

    Строки режем как байты, а декодируем потом. Если резать уже декодированный текст,
    Python считает концом строки и символы вроде U+2028, которые могут встретиться
    внутри JSON (например, в комментарии к правке), и событие развалится на части.
    """
    for raw in raw_lines:
        yield raw.decode("utf-8")


def parse_sse(lines: Iterable[str]) -> Iterator[SseEvent]:
    """Превращает строки ответа сервера в события SseEvent.

    Генератор: отдаёт события по одному, по мере поступления строк,
    поэтому работает с бесконечным потоком.
    """
    event_type = "message"
    event_id = None
    data_lines: list[str] = []

    for line in lines:
        if line == "":
            # Пустая строка — конец события. Без data событие не отдаём.
            if data_lines:
                yield SseEvent(event=event_type, id=event_id, data="\n".join(data_lines))
            event_type, event_id, data_lines = "message", None, []
            continue

        if line.startswith(":"):
            continue  # комментарий

        field, _, value = line.partition(":")
        value = value.removeprefix(" ")  # по стандарту SSE убирается один пробел после ":"

        if field == "event":
            event_type = value
        elif field == "id":
            event_id = value
        elif field == "data":
            data_lines.append(value)  # data может занимать несколько строк
        # остальные поля (например, retry) нам не нужны
