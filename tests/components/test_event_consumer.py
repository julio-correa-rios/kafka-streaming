import signal

from confluent_kafka import Message

from src.event_consumer import EventConsumer
from src.event_producer import EventProducer

EVENTS = [("first", "a"), ("second", "b")]


def test_event_consumer_accepts_group_and_offset_reset(monkeypatch):
    captured = {}

    class FakeConsumer:
        def __init__(self, config):
            captured["config"] = config

        def subscribe(self, topics):
            captured["topics"] = topics

    monkeypatch.setattr("src.event_consumer.Consumer", FakeConsumer)
    monkeypatch.setenv("KAFKA_TOPIC", "consumer-groups-lab")

    EventConsumer(group_id="consumer-group-d", offset_reset="latest")

    assert captured["config"]["group.id"] == "consumer-group-d"
    assert captured["config"]["auto.offset.reset"] == "latest"
    assert captured["topics"] == ["consumer-groups-lab"]


def test_event_consumer(topic):
    producer = EventProducer()
    for key, value in EVENTS:
        producer.publish(key, value)
    producer.flush()

    received = []
    consumer = EventConsumer()
    count = consumer.consume(received.append, limit=len(EVENTS))
    consumer.close()

    assert count == len(EVENTS)
    assert [m.key().decode() for m in received] == ["first", "second"]


def test_event_consumer_stops_on_timeout(topic):
    consumer = EventConsumer()
    count = consumer.consume(fail_on_message, limit=1, timeout=5.0)
    consumer.close()

    assert count == 0


def fail_on_message(message: Message) -> None:
    raise AssertionError(f"Unexpected message: {message.key()}")


def test_sigint_before_loop_stops_without_polling(monkeypatch):
    consumer = EventConsumer.__new__(EventConsumer)

    class MustNotPoll:
        def poll(self, timeout):
            raise AssertionError("poll() should not run after SIGINT")

    consumer._consumer = MustNotPoll()
    current_handler = signal.default_int_handler

    def install_handler(sig, handler):
        nonlocal current_handler
        previous_handler = current_handler
        current_handler = handler
        if handler == consumer._stop:
            handler(sig, None)
        return previous_handler

    monkeypatch.setattr(signal, "signal", install_handler)

    count = consumer.consume(lambda message: None)

    assert count == 0


def test_sigint_inside_loop_finishes_current_message(monkeypatch):
    consumer = EventConsumer.__new__(EventConsumer)

    class FakeMessage:
        def error(self):
            return None

        def key(self):
            return b"test-event"

        def partition(self):
            return 0

        def offset(self):
            return 0

    message = FakeMessage()
    actions = []

    class OneMessage:
        def __init__(self):
            self.poll_count = 0

        def poll(self, timeout):
            self.poll_count += 1
            return message

        def commit(self, message, asynchronous):
            actions.append(("commit", message, asynchronous))

    fake_consumer = OneMessage()
    consumer._consumer = fake_consumer
    consumer._group_id = "test-consumer-group"
    current_handler = signal.default_int_handler

    def install_handler(sig, handler):
        nonlocal current_handler
        previous_handler = current_handler
        current_handler = handler
        return previous_handler

    monkeypatch.setattr(signal, "signal", install_handler)
    handled = []

    def handle(received):
        actions.append(("handle", received))
        handled.append(received)
        current_handler(signal.SIGINT, None)

    count = consumer.consume(handle)

    assert handled == [message]
    assert count == 1
    assert fake_consumer.poll_count == 1
    assert actions == [
    ("handle", message),
    ("commit", message, False),
    ]