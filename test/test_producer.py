from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from src import producer


class ProducerTests(unittest.TestCase):
    def test_generates_and_acknowledges_twenty_distinct_events(self):
        client = Mock()
        pending = []
        client.produce.side_effect = lambda *args, **kwargs: pending.append(kwargs)
        def flush(timeout):
            for index, item in enumerate(pending):
                message = SimpleNamespace(value=lambda item=item:item['value'], topic=lambda:'application-logs', partition=lambda:0, offset=lambda index=index:index)
                item['on_delivery'](None, message)
            return 0
        client.flush.side_effect = flush
        output = StringIO()
        with patch.object(producer, 'Producer', return_value=client), patch.object(producer.time, 'sleep') as sleep, \
             patch('sys.argv', ['producer', '--service', 'payments', '--count', '20', '--interval', '0.1', '--seed', '42']), redirect_stdout(output):
            self.assertEqual(producer.main(), 0)
        events = [json.loads(item['value']) for item in pending]
        self.assertEqual(len(events), 20)
        self.assertEqual(len({event['event_id'] for event in events}), 20)
        self.assertEqual(sleep.call_count, 19)
        for item, event in zip(pending, events):
            self.assertEqual(item['key'], 'payments:payments-1')
            self.assertIn(event['event_id'], output.getvalue())

    def test_invalid_cli_is_rejected_before_kafka_client_creation(self):
        cases = [('--count', '0'), ('--interval', '-1'), ('--interval', 'nan'),
                 ('--service', ' '), ('--instance-id', ''), ('--message', ''), ('--level', 'BAD')]
        for option, value in cases:
            with self.subTest(option=option, value=value), patch.object(producer, 'Producer') as factory, \
                 patch('sys.argv', ['producer', option, value]), redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit) as error:
                    producer.main()
                self.assertEqual(error.exception.code, 2)
                factory.assert_not_called()
