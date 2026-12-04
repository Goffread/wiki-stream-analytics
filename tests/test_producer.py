from producer.sse import parse_sse
from producer.wiki_producer import is_canary, message_key


def test_parse_sse_single_event():
    lines = [":ok", "", "event: message", "id: 42", 'data: {"a": 1}', ""]
    events = list(parse_sse(lines))
    assert len(events) == 1
    assert events[0].event == "message"
    assert events[0].id == "42"
    assert events[0].data == '{"a": 1}'


def test_parse_sse_multiline_data_joined():
    events = list(parse_sse(["data: line1", "data: line2", ""]))
    assert events[0].data == "line1\nline2"


def test_parse_sse_event_without_trailing_blank_line_not_emitted():
    # Событие ещё не закончено (соединение оборвалось посреди) — не отдаём половину.
    assert list(parse_sse(["data: partial"])) == []


def test_parse_sse_fields_reset_between_events():
    lines = ["event: error", "id: 1", "data: x", "", "data: y", ""]
    events = list(parse_sse(lines))
    assert events[1].event == "message"
    assert events[1].id is None


def test_is_canary():
    assert is_canary({"meta": {"domain": "canary"}})
    assert not is_canary({"meta": {"domain": "ru.wikipedia.org"}})
    assert not is_canary({})


def test_message_key():
    assert message_key({"meta": {"domain": "ru.wikipedia.org"}}) == b"ru.wikipedia.org"
    assert message_key({"meta": {}}) is None
