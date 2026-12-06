"""Publish a bounded number of structured logs and wait for delivery acknowledgments."""

import argparse
from datetime import UTC, datetime
import json
import math
import random
import sys
import time
from uuid import uuid4

from confluent_kafka import KafkaException, Producer

from src.events import EventValidationError, LEVELS, validate_event

LOG_TEMPLATES = {
    'orders': (
        ('INFO', 'Order received'),
        ('INFO', 'Order validated'),
        ('INFO', 'Order created'),
        ('WARNING', 'Inventory check is slow'),
        ('ERROR', 'Order rejected: item unavailable'),
    ),
    'payments': (
        ('INFO', 'Payment started'),
        ('INFO', 'Payment authorized'),
        ('INFO', 'Payment succeeded'),
        ('WARNING', 'Payment provider response is slow'),
        ('ERROR', 'Payment provider timed out'),
    ),
}


def build_event(args, rng):
    if args.message is None:
        level, message = rng.choice(LOG_TEMPLATES.get(args.service, (('INFO', 'Application event'),)))
    else:
        level, message = 'INFO', args.message
    return validate_event({
        'event_id': str(uuid4()),
        'timestamp': datetime.now(UTC).isoformat(),
        'service': args.service,
        'instance_id': args.instance_id,
        'level': args.level or level,
        'message': message,
    })

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap-servers', default='127.0.0.1:9092')
    parser.add_argument('--topic', default='application-logs')
    parser.add_argument('--service', default='orders')
    parser.add_argument('--instance-id', help='Defaults to <service>-1')
    parser.add_argument('--level', choices=LEVELS, help='Override generated severity')
    parser.add_argument('--message', help='Use a fixed message instead of generated samples')
    parser.add_argument('--seed', type=int, help='Repeat the same sample choices (IDs and timestamps stay fresh)')
    parser.add_argument('--count', type=int, default=1, help='Number of logs to send (positive integer)')
    parser.add_argument('--interval', type=float, default=0, help='Seconds between logs (default: 0)')
    args = parser.parse_args()
    if args.count < 1:
        parser.error('--count must be a positive integer')
    if not math.isfinite(args.interval) or args.interval < 0:
        parser.error('--interval must be a finite, nonnegative number')
    args.instance_id = args.instance_id if args.instance_id is not None else f'{args.service}-1'
    rng = random.Random(args.seed)
    # Reject invalid CLI fields before constructing a Kafka client.
    try:
        first_event = build_event(args, rng)
    except EventValidationError as exc:
        parser.error(str(exc))
    errors = []

    def on_delivery(error, message):
        if error is not None:
            errors.append(str(error))
        else:
            delivered_event = json.loads(message.value())
            print(
                f"Delivered event_id={delivered_event['event_id']} "
                f'topic={message.topic()} partition={message.partition()} '
                f'offset={message.offset()}'
            )

    try:
        producer = Producer({
            'bootstrap.servers': args.bootstrap_servers,
            'client.id': f"logrelay-{args.instance_id}",
            'acks': 'all',
            'message.timeout.ms': 10000,
        })
        for index in range(args.count):
            event = first_event if index == 0 else build_event(args, rng)
            producer.produce(
                args.topic,
                key=f'{args.service}:{args.instance_id}',
                value=json.dumps(event).encode('utf-8'),
                on_delivery=on_delivery,
            )
            producer.poll(0)  # Serve delivery callbacks while generating logs.
            if index < args.count - 1:
                time.sleep(args.interval)
        # produce() queues locally; flush() waits and invokes delivery callbacks.
        outstanding = producer.flush(timeout=12)
        if outstanding:
            raise RuntimeError(f'{outstanding} log(s) still awaiting delivery; outcome unknown')
        if errors:
            raise RuntimeError('; '.join(errors))
    except (KafkaException, BufferError, RuntimeError) as exc:
        print(f'Log delivery was not confirmed: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
