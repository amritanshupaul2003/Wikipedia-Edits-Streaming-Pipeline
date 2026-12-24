from producer.main import ID_HEADER, message_key, send
from producer.sse import Event, parse_sse


def test_parse_sse_handles_comments_ids_and_multiline_data():
    lines = [b":ok", b"", b"event: message", b"id: [1]", b'data: {"a":', b"data: 1}", b"", b"id: x"]
    assert list(parse_sse(lines)) == [Event("[1]", '{"a":\n1}')]


def test_parse_sse_keeps_colons_and_unicode():
    lines = ['data: {"t": "詞條: x"}'.encode(), b""]
    assert next(parse_sse(lines)).data == '{"t": "詞條: x"}'


def test_key_is_the_wiki_and_bad_json_is_tolerated():
    assert message_key('{"wiki": "enwiki"}') == "enwiki"
    assert message_key("{broken") is None
    assert message_key("[1]") is None


def test_send_retries_when_the_buffer_is_full():
    class Kafka:
        failures, sent = 2, []

        def produce(self, topic, **message):
            if self.failures:
                self.failures -= 1
                raise BufferError
            self.sent.append(message)

        def poll(self, timeout):
            pass

    kafka = Kafka()
    send(kafka, Event("[42]", '{"wiki": "enwiki"}'))
    assert len(kafka.sent) == 1
    assert kafka.sent[0]["headers"] == [(ID_HEADER, "[42]")]
