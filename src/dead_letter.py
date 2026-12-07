"""Preserve rejected Kafka records and wait for broker acknowledgment."""

import base64
from datetime import UTC, datetime
import json

from confluent_kafka import KafkaException, Producer


class DeadLetterPublishError(RuntimeError):
    """The DLQ write was not confirmed; the source offset must not advance."""


class DeadLetterPublisher:
    def __init__(self, bootstrap_servers, topic='application-logs-dlq'):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.producer = None

    def publish(self, message, group_id, error):
        def encode(value):
            return base64.b64encode(value).decode('ascii') if value is not None else None

        record = {
            'source_topic': message.topic(),
            'source_partition': message.partition(),
            'source_offset': message.offset(),
            'consumer_group': group_id,
            'failed_at': datetime.now(UTC).isoformat(),
            'error_type': type(error).__name__,
            'error': str(error),
            'raw_value_base64': encode(message.value()),
            'raw_key_base64': encode(message.key()),
        }
        # The key identifies retries but does not itself deduplicate Kafka records.
        key = json.dumps([group_id, message.topic(), message.partition(), message.offset()],
                         separators=(',', ':')).encode('utf-8')
        reports = []

        def on_delivery(delivery_error, delivered_message):
            reports.append(delivery_error)

        try:
            # Valid-only streams never need to construct a producer.
            if self.producer is None:
                self.producer = Producer({
                    'bootstrap.servers': self.bootstrap_servers,
                    'client.id': 'logrelay-dlq',
                    'acks': 'all',
                    'message.timeout.ms': 10000,
                })
            self.producer.produce(self.topic, key=key,
                                  value=json.dumps(record).encode('utf-8'),
                                  on_delivery=on_delivery)
            outstanding = self.producer.flush(timeout=12)
        except (KafkaException, BufferError) as exc:
            raise DeadLetterPublishError(f'DLQ publication failed: {exc}') from exc
        if outstanding or not reports:
            raise DeadLetterPublishError('DLQ delivery was not confirmed before the deadline')
        if reports[0] is not None:
            raise DeadLetterPublishError(f'DLQ delivery failed: {reports[0]}')
