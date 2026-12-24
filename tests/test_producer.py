from producer.sse import decode_lines, parse_sse
from producer.wiki_producer import is_canary, message_key

# U+2028 (LINE SEPARATOR) допустим внутри JSON-строки без экранирования.
# В исходнике только escape \u2028: сам символ невидим, и редакторы (VS Code) предлагают
# его удалить, и тест перестал бы проверять то, что должен.
LS = "\u2028"


def test_line_separator_inside_json_does_not_split_event():
    raw = [f'data: {{"comment": "a{LS}b"}}'.encode(), b""]
    events = list(parse_sse(decode_lines(raw)))
    assert len(events) == 1
    assert events[0].data == f'{{"comment": "a{LS}b"}}'


def test_str_splitlines_would_break_on_line_separator():
    # Почему режем байты: так вёл бы себя текстовый режим.
    assert len(f"a{LS}b".splitlines()) == 2
    assert len(f"a{LS}b".encode().splitlines()) == 1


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
