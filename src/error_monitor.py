"""Read logs independently and print alerts only for ERROR events."""

import argparse
import json
import signal
import sys

from confluent_kafka import Consumer, KafkaException

from src.events import EventValidationError, validate_event


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap-servers', default='127.0.0.1:9092')
    parser.add_argument('--topic', default='application-logs')
    parser.add_argument('--group-id', default='logrelay-error-monitor')
    args = parser.parse_args()

    running = True

    def handle_shutdown(signum, frame):
        nonlocal running
        running = False

    consumer = None
    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            signal.signal(signum, handle_shutdown)
        consumer = Consumer({
            'bootstrap.servers': args.bootstrap_servers,
            'group.id': args.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'enable.auto.offset.store': False,
        })
        consumer.subscribe([args.topic])
        print(f'Monitoring topic={args.topic} group={args.group_id}. Press Ctrl+C to stop.',
              file=sys.stderr, flush=True)

        while running:
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            value = message.value()
            try:
                event = validate_event(json.loads(value.decode('utf-8')) if value is not None else None)
            except (UnicodeDecodeError, json.JSONDecodeError, EventValidationError) as exc:
                print(
                    f'WARNING: skipping invalid event group={args.group_id} '
                    f'topic={message.topic()} partition={message.partition()} '
                    f'offset={message.offset()} reason={str(exc)!r}',
                    file=sys.stderr, flush=True,
                )
                consumer.commit(message=message, asynchronous=False)
                continue
            if event['level'] == 'ERROR':
                print('ALERT ' + json.dumps(event, ensure_ascii=False), flush=True)
            # Ignored severities are processed too: advance past every valid record.
            consumer.commit(message=message, asynchronous=False)
        print('Stopping error monitor.', file=sys.stderr)
    except KeyboardInterrupt:
        print('\nStopping error monitor.', file=sys.stderr)
    except (KafkaException, EventValidationError, OSError) as exc:
        print(f'Error monitor failed: {exc}', file=sys.stderr)
        return 1
    finally:
        if consumer is not None:
            consumer.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
