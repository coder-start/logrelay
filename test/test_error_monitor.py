from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
import json
import signal
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from confluent_kafka import KafkaException

from src import dead_letter, error_monitor
from src.events import LEVELS
from test_events import valid_event


class ErrorMonitorTests(unittest.TestCase):
    def run_monitor(self, payloads, failure=None, shutdown_signal=signal.SIGTERM, stop_after_commit=False):
        client = Mock()
        handlers, committed_output, operations = {}, [], []
        pending = iter(enumerate(payloads))
        def poll(timeout):
            item = next(pending, None)
            if item is None:
                handlers[shutdown_signal](shutdown_signal, None)
                return None
            offset, payload = item
            return SimpleNamespace(error=lambda:None, value=lambda:payload,
                topic=lambda:'application-logs', partition=lambda:0, offset=lambda:offset)
        client.poll.side_effect = poll
        output, errors = StringIO(), StringIO()
        def commit(**kwargs):
            operations.append('kafka_commit')
            committed_output.append(output.getvalue())
            if failure == 'commit':
                raise KafkaException('commit failed')
            if stop_after_commit:
                handlers[shutdown_signal](shutdown_signal, None)
        client.commit.side_effect = commit
        real_print = print
        def printing(*args, **kwargs):
            if args and str(args[0]).startswith('WARNING:'):
                operations.append('warning')
                if failure == 'warning_print':
                    raise OSError('warning output unavailable')
            if failure == 'print' and args and str(args[0]).startswith('ALERT '):
                raise BrokenPipeError('alert output unavailable')
            return real_print(*args, **kwargs)
        with patch.object(error_monitor, 'Consumer', return_value=client) as factory, \
             patch.object(error_monitor.signal, 'signal', side_effect=lambda number, handler:handlers.update({number:handler})), \
             patch.object(error_monitor, 'print', side_effect=printing, create=True), \
             patch('sys.argv', ['error_monitor']), redirect_stdout(output), redirect_stderr(errors):
            status = error_monitor.main()
        client.close.assert_called_once()
        config = factory.call_args.args[0]
        self.assertEqual(config['group.id'], 'logrelay-error-monitor')
        self.assertFalse(config['enable.auto.commit'])
        self.assertFalse(config['enable.auto.offset.store'])
        return SimpleNamespace(status=status, client=client, output=output.getvalue(),
            errors=errors.getvalue(), committed_output=committed_output, operations=operations)

    def payload(self, level='ERROR'):
        event = valid_event()
        event['level'] = level
        return json.dumps(event).encode()

    def test_alerts_only_for_error_and_commits_all_valid_levels(self):
        result = self.run_monitor([self.payload(level) for level in LEVELS])
        self.assertEqual(result.status, 0)
        lines = result.output.splitlines()
        self.assertEqual(len(lines), 1)
        self.assertTrue(lines[0].startswith('ALERT '))
        self.assertEqual(json.loads(lines[0][6:])['level'], 'ERROR')
        self.assertEqual(result.client.commit.call_count, len(LEVELS))
        self.assertTrue(all(call.kwargs['asynchronous'] is False for call in result.client.commit.call_args_list))

    def test_alert_is_printed_before_offset_commit(self):
        result = self.run_monitor([self.payload()])
        self.assertEqual(result.status, 0)
        self.assertIn('ALERT ', result.committed_output[0])
        event = json.loads(result.output.removeprefix('ALERT '))
        self.assertEqual(event['service'], 'orders')
        self.assertEqual(event['event_id'], valid_event()['event_id'])

    def test_alert_message_is_escaped_onto_one_line(self):
        event = valid_event()
        event.update(level='ERROR', message='first line\nsecond line')
        result = self.run_monitor([json.dumps(event).encode()])
        self.assertEqual(len(result.output.splitlines()), 1)
        self.assertEqual(json.loads(result.output[6:])['message'], event['message'])

    def test_invalid_record_warns_and_commits_without_alert_or_dlq(self):
        for payload in (None, b'null', b'[]', b'{}', b'bad json', b'\xff'):
            with self.subTest(payload=payload), patch.object(dead_letter, 'Producer', side_effect=AssertionError('monitor must not publish to DLQ')) as producer:
                result = self.run_monitor([payload])
                producer.assert_not_called()
                self.assertEqual(result.status, 0)
                self.assertEqual(result.output, '')
                result.client.commit.assert_called_once()
                self.assertEqual(result.operations, ['warning', 'kafka_commit'])
                self.assertFalse(result.client.commit.call_args.kwargs['asynchronous'])
                self.assertIn('WARNING: skipping invalid event', result.errors)
                self.assertIn('partition=0 offset=0', result.errors)

    def test_valid_invalid_valid_warns_then_alerts_and_commits_all(self):
        result = self.run_monitor([self.payload('INFO'), b'{}', self.payload()])
        self.assertEqual(result.status, 0)
        self.assertEqual([call.kwargs['message'].offset() for call in result.client.commit.call_args_list], [0, 1, 2])
        self.assertEqual(len(result.output.splitlines()), 1)
        self.assertEqual(json.loads(result.output[6:])['level'], 'ERROR')
        self.assertIn('offset=1', result.errors)

    def test_invalid_record_commit_failure_stops_before_later_record(self):
        result = self.run_monitor([b'{}', self.payload()], failure='commit')
        self.assertEqual(result.status, 1)
        result.client.commit.assert_called_once()
        result.client.poll.assert_called_once()
        self.assertEqual(result.output, '')
        self.assertIn('WARNING: skipping invalid event', result.errors)

    def test_warning_output_failure_stops_without_committing(self):
        result = self.run_monitor([b'{}', self.payload()], failure='warning_print')
        self.assertEqual(result.status, 1)
        self.assertEqual(result.operations, ['warning'])
        result.client.commit.assert_not_called()
        result.client.poll.assert_called_once()
        self.assertEqual(result.output, '')

    def test_print_failure_does_not_commit(self):
        result = self.run_monitor([self.payload()], failure='print')
        self.assertEqual(result.status, 1)
        result.client.commit.assert_not_called()

    def test_commit_failure_stops_after_printing(self):
        result = self.run_monitor([self.payload()], failure='commit')
        self.assertEqual(result.status, 1)
        self.assertEqual(len(result.output.splitlines()), 1)

    def test_both_signals_allow_current_record_to_finish(self):
        for signum in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signum=signum):
                result = self.run_monitor([self.payload(), self.payload()], shutdown_signal=signum, stop_after_commit=True)
                self.assertEqual(result.status, 0)
                result.client.commit.assert_called_once()
                self.assertEqual(len(result.output.splitlines()), 1)
