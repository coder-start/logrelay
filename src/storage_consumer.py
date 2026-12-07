"""Store validated Kafka logs in PostgreSQL, then commit their offsets."""

import argparse
from datetime import datetime
import json
import signal
import sys

from confluent_kafka import Consumer, KafkaException
import psycopg

from src.events import EventValidationError, validate_event
from src.dead_letter import DeadLetterPublisher, DeadLetterPublishError
from src.config import ConfigurationError, database_options

INSERT_LOG = """
    INSERT INTO logs (
        event_id, event_timestamp, service, instance_id, level, message,
        kafka_topic, kafka_partition, kafka_offset
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
"""


class EventIdConflictError(EventValidationError):
    """An existing event ID was reused with different logical content."""


def store_log(connection, event, message):
    """Insert or verify a replay. The caller owns transaction commit/rollback."""
    cursor = connection.execute(INSERT_LOG, (
        event['event_id'], event['timestamp'], event['service'],
        event['instance_id'], event['level'], event['message'],
        message.topic(), message.partition(), message.offset(),
    ))
    if cursor.rowcount:
        return True

    # The unique index resolves concurrent inserts first. A separate SELECT under
    # READ COMMITTED can then see the winning transaction's committed row.
    existing = connection.execute(
        """SELECT event_timestamp, service, instance_id, level, message
           FROM logs WHERE event_id=%s FOR SHARE""",
        (event['event_id'],),
    ).fetchone()
    if existing is None:
        # A concurrent deletion or unexpected state is not proof of bad input.
        raise psycopg.OperationalError('Unable to verify an existing event; retry after recovery')
    expected = (datetime.fromisoformat(event['timestamp']), event['service'],
                event['instance_id'], event['level'], event['message'])
    fields = ('timestamp', 'service', 'instance_id', 'level', 'message')
    changed = [name for name, saved, incoming in zip(fields, existing, expected) if saved != incoming]
    if changed:
        raise EventIdConflictError(
            f"event_id already exists with different content; changed fields: {', '.join(changed)}"
        )
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap-servers', default='127.0.0.1:9092')
    parser.add_argument('--topic', default='application-logs')
    parser.add_argument('--group-id', default='logrelay-postgres')
    parser.add_argument('--dlq-topic', default='application-logs-dlq')
    args = parser.parse_args()
    if args.topic == args.dlq_topic:
        parser.error('--topic and --dlq-topic must be different')
    dead_letter = DeadLetterPublisher(args.bootstrap_servers, args.dlq_topic)
    try:
        connection_options = database_options()
    except ConfigurationError as exc:
        parser.error(str(exc))

    running = True

    def handle_shutdown(signum, frame):
        nonlocal running
        running = False

    consumer = None
    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            signal.signal(signum, handle_shutdown)
        with psycopg.connect(**connection_options, connect_timeout=5) as connection:
            consumer = Consumer({
                'bootstrap.servers': args.bootstrap_servers,
                'group.id': args.group_id,
                'auto.offset.reset': 'earliest',
                'enable.auto.commit': False,
                'enable.auto.offset.store': False,
            })
            consumer.subscribe([args.topic])
            print(
                f'Listening topic={args.topic} group={args.group_id} '
                'storage=postgres. Press Ctrl+C to stop.',
                flush=True,
            )

            while running:
                message = consumer.poll(timeout=1.0)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())

                value = message.value()
                try:
                    event = validate_event(json.loads(value.decode('utf-8')) if value is not None else None)
                    inserted = store_log(connection, event, message)
                except (UnicodeDecodeError, json.JSONDecodeError, EventValidationError) as exc:
                    if isinstance(exc, EventIdConflictError):
                        connection.rollback()
                    print(
                        f'WARNING: invalid event group={args.group_id} '
                        f'topic={message.topic()} partition={message.partition()} '
                        f'offset={message.offset()} reason={str(exc)!r}; publishing to {args.dlq_topic}',
                        file=sys.stderr, flush=True,
                    )
                    dead_letter.publish(message, args.group_id, exc)
                    consumer.commit(message=message, asynchronous=False)
                    continue
                connection.commit()
                # Kafka progress advances only after PostgreSQL commits successfully.
                # A redelivered event_id is already durable and can be acknowledged.
                consumer.commit(message=message, asynchronous=False)
                action = 'Stored' if inserted else 'Already stored'
                print(
                    f'{action} topic={message.topic()} partition={message.partition()} '
                    f'offset={message.offset()}',
                    flush=True,
                )
            print('\nStopping consumer.')
    except KeyboardInterrupt:
        print('\nStopping consumer.')
    except psycopg.Error as exc:
        # Driver messages may contain a connection string or sensitive SQL values.
        print(f'Database operation failed ({type(exc).__name__}, SQLSTATE={exc.sqlstate or "unavailable"}). '
              'Kafka progress was not advanced for this record.', file=sys.stderr)
        return 1
    except (KafkaException, DeadLetterPublishError, EventValidationError, OSError) as exc:
        print(f'Consumer failed: {exc}', file=sys.stderr)
        return 1
    finally:
        if consumer is not None:
            consumer.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
