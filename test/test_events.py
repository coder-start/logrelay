import argparse
from datetime import datetime
import random
import unittest
from uuid import UUID

from src.events import EventValidationError, LEVELS, validate_event
from src.producer import build_event


def valid_event():
    return {
        'event_id': 'a25672ec-127c-4c3f-bf04-7bb269c62d31',
        'timestamp': '2026-12-06T10:00:00+00:00',
        'service': 'orders', 'instance_id': 'orders-1',
        'level': 'INFO', 'message': 'Order created',
    }


class EventTests(unittest.TestCase):
    def test_accepts_contract_and_timezone_offsets(self):
        for stamp in ('2026-12-06T10:00:00Z', '2026-12-06T15:30:00+05:30'):
            event = valid_event()
            event['timestamp'] = stamp
            self.assertIs(validate_event(event), event)

    def test_rejects_non_objects(self):
        for value in (None, [], 'text', 5, True):
            with self.subTest(value=value), self.assertRaises(EventValidationError):
                validate_event(value)

    def test_required_fields_and_types(self):
        for field in valid_event():
            event = valid_event()
            del event[field]
            with self.subTest(field=field, reason='missing'), self.assertRaisesRegex(EventValidationError, field):
                validate_event(event)
            for value in ('', '   ', None, 7, True, []):
                event = valid_event()
                event[field] = value
                with self.subTest(field=field, value=value), self.assertRaisesRegex(EventValidationError, field):
                    validate_event(event)

    def test_invalid_field_values(self):
        cases = [('event_id', 'not-a-uuid'), ('timestamp', 'yesterday'),
                 ('timestamp', '2026-12-06T10:00:00'), ('timestamp', '2026-02-30T10:00:00Z'),
                 ('service', 'orders:one'), ('instance_id', 'instance with spaces'),
                 ('level', 'info'), ('level', 'FATAL')]
        for field, value in cases:
            event = valid_event()
            event[field] = value
            with self.subTest(field=field, value=value), self.assertRaisesRegex(EventValidationError, field):
                validate_event(event)

    def test_unknown_fields_are_rejected(self):
        event = valid_event()
        event['extra'] = 'unexpected'
        with self.assertRaisesRegex(EventValidationError, 'unexpected fields'):
            validate_event(event)

    def test_all_supported_levels(self):
        for level in LEVELS:
            event = valid_event()
            event['level'] = level
            validate_event(event)


class GeneratorTests(unittest.TestCase):
    def args(self, service='orders', message=None, level=None):
        return argparse.Namespace(service=service, instance_id=f'{service}-1', message=message, level=level)

    def test_profiles_generate_varied_valid_events_with_fresh_ids(self):
        for service in ('orders', 'payments'):
            rng = random.Random(42)
            events = [build_event(self.args(service), rng) for _ in range(20)]
            self.assertEqual(len({event['event_id'] for event in events}), 20)
            self.assertGreater(len({event['message'] for event in events}), 1)
            self.assertEqual({event['level'] for event in events}, {'INFO', 'WARNING', 'ERROR'})
            for event in events:
                validate_event(event)
                UUID(event['event_id'])
                self.assertIsNotNone(datetime.fromisoformat(event['timestamp']).tzinfo)
                self.assertEqual(event['service'], service)

    def test_seed_repeats_choices_not_ids(self):
        def generate():
            rng = random.Random(7)
            return [build_event(self.args(), rng) for _ in range(10)]
        first, second = generate(), generate()
        self.assertEqual([(e['level'], e['message']) for e in first], [(e['level'], e['message']) for e in second])
        self.assertTrue({e['event_id'] for e in first}.isdisjoint(e['event_id'] for e in second))

    def test_custom_message_and_level(self):
        event = build_event(self.args('custom', 'Custom log', 'CRITICAL'), random.Random())
        self.assertEqual((event['level'], event['message']), ('CRITICAL', 'Custom log'))
        event = build_event(self.args(message='Explicit message'), random.Random())
        self.assertEqual(event['level'], 'INFO')
