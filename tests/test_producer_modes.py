"""Exercise the pinned Kafka client futures locally, without contacting brokers."""
import sys
from unittest.mock import Mock, patch

import pytest
from kafka.producer.future import FutureProduceResult, FutureRecordMetadata
from kafka.structs import TopicPartition

from producer import main
from producer.event_generator import GeneratorConfig, event_stream
from producer.kafka_sink import DeliveryError, send_events


@pytest.mark.parametrize("mode", ["count", "continuous"])
def test_cli_propagates_broker_failure_and_closes(mode, monkeypatch):
    producer = Mock()
    producer.send.return_value.get.side_effect = RuntimeError("rejected")
    monkeypatch.setattr(sys, "argv", ["producer", "--mode", mode, "--count", "2", "--batch-size", "2"])
    with patch.object(main, "make_producer", return_value=producer), pytest.raises(DeliveryError) as error:
        main.main()
    assert error.value.delivered == 0 and error.value.failed == 2
    producer.close.assert_called_once_with(timeout=10)


def test_pinned_client_resolves_only_after_flush():
    results = [FutureProduceResult(TopicPartition("test", 0)) for _ in range(3)]
    producer = Mock()
    producer.send.side_effect = [
        FutureRecordMetadata(result, 0, 0, None, 0, 0, 0) for result in results
    ]

    def flush(timeout):
        assert timeout > 0
        results[0].success((1, 0, None))  # offset, timestamp, no per-record errors
        results[1].failure(RuntimeError("rejected"))
        # The last record is still pending when flush times out.
        raise TimeoutError

    producer.flush.side_effect = flush
    with pytest.raises(DeliveryError) as error:
        send_events(producer, "test", event_stream(GeneratorConfig(), max_events=3))
    report = error.value
    assert (report.attempted, report.delivered, report.failed, report.unconfirmed) == (3, 1, 1, 1)
