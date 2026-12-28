"""Delivery accounting without a running Kafka broker."""

import math
from unittest.mock import Mock

import pytest
from kafka import KafkaProducer
from kafka.errors import KafkaTimeoutError

from producer import batch_emit, kafka_sink
from producer.event_generator import GeneratorConfig, event_stream


def events(count):
    return event_stream(GeneratorConfig(seed=13), max_events=count)


def receipt(error=None):
    future = Mock(spec=["get"])
    future.get.side_effect = error
    return future


def assert_counts(error, attempted, delivered, failed, unconfirmed):
    counts = error.attempted, error.delivered, error.failed, error.unconfirmed
    assert all(type(count) is int for count in counts)
    assert counts == (attempted, delivered, failed, unconfirmed)


def assert_bounded(method):
    assert method.called
    for call in method.call_args_list:
        timeout = call.kwargs["timeout"]
        assert math.isfinite(timeout) and timeout >= 0


def test_success_confirms_bounded_chunks_before_consuming_more(monkeypatch):
    monkeypatch.setattr(kafka_sink, "CHUNK_SIZE", 2)
    producer = Mock(spec=KafkaProducer)
    futures = [receipt() for _ in range(5)]
    producer.send.side_effect = futures

    def stream():
        for i, event in enumerate(events(5)):
            if i and i % 2 == 0:
                assert producer.flush.call_count == i // 2
                futures[i - 1].get.assert_called_once_with(timeout=0)
            yield event

    sent = kafka_sink.send_events(producer, "payments", stream())
    assert type(sent) is int and sent == 5
    assert producer.flush.call_count == 3
    assert_bounded(producer.flush)
    for future in futures:
        future.get.assert_called_once_with(timeout=0)


def test_empty_stream_sends_nothing():
    producer = Mock(spec=KafkaProducer)
    assert kafka_sink.send_events(producer, "payments", events(0)) == 0
    producer.send.assert_not_called()


@pytest.mark.parametrize("synchronous", [True, False])
def test_failed_send_never_counts_as_delivered(synchronous):
    producer = Mock(spec=KafkaProducer)
    failure = RuntimeError("rejected")
    producer.send.side_effect = [failure if synchronous else receipt(failure)]
    with pytest.raises(kafka_sink.DeliveryError) as caught:
        kafka_sink.send_events(producer, "payments", events(1))
    assert_counts(caught.value, 1, 0, 1, 0)


@pytest.mark.parametrize("timeout", [TimeoutError, KafkaTimeoutError])
def test_timeout_still_checks_each_future_and_separates_unknowns(timeout):
    producer = Mock(spec=KafkaProducer)
    futures = [receipt(timeout()), receipt(RuntimeError("rejected")), receipt()]
    producer.send.side_effect = [futures[0], ValueError("send failed"), *futures[1:]]
    producer.flush.side_effect = KafkaTimeoutError("flush timed out")
    with pytest.raises(kafka_sink.DeliveryError) as caught:
        kafka_sink.send_events(producer, "payments", events(4))
    assert_counts(caught.value, 4, 1, 2, 1)
    assert_bounded(producer.flush)
    for future in futures:
        future.get.assert_called_once_with(timeout=0)


def test_flush_failure_is_reported_even_if_all_receipts_are_confirmed():
    producer = Mock(spec=KafkaProducer)
    producer.send.return_value = receipt()
    producer.flush.side_effect = RuntimeError("flush failed")
    with pytest.raises(kafka_sink.DeliveryError) as caught:
        kafka_sink.send_events(producer, "payments", events(1))
    assert_counts(caught.value, 1, 1, 0, 0)


def test_totals_include_previous_chunks_and_stop_after_failed_chunk(monkeypatch):
    monkeypatch.setattr(kafka_sink, "CHUNK_SIZE", 2)
    producer = Mock(spec=KafkaProducer)
    producer.send.side_effect = [receipt(), receipt(), RuntimeError("send failed"), receipt()]
    stream = events(5)
    with pytest.raises(kafka_sink.DeliveryError) as caught:
        kafka_sink.send_events(producer, "payments", stream)
    assert_counts(caught.value, 4, 3, 1, 0)
    assert producer.send.call_count == 4
    assert len(list(stream)) == 1


@pytest.mark.parametrize("failure", [False, True])
def test_scheduler_closes_producer_and_propagates_delivery_errors(monkeypatch, failure):
    producer = Mock(spec=KafkaProducer)
    producer.send.return_value = receipt(RuntimeError("rejected") if failure else None)
    monkeypatch.setattr(batch_emit, "make_producer", lambda bootstrap: producer)
    if failure:
        with pytest.raises(kafka_sink.DeliveryError) as caught:
            batch_emit.emit_batch("offline", "payments", count=1, seed=13, users=10)
        assert_counts(caught.value, 1, 0, 1, 0)
    else:
        assert batch_emit.emit_batch("offline", "payments", count=1, seed=13, users=10) == 1
    producer.close.assert_called_once()
    assert_bounded(producer.close)
