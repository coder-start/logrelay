from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
import json
import signal
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

from confluent_kafka import KafkaException
import psycopg

from src import storage_consumer
from test_events import valid_event


class ConsumerStorageTests(unittest.TestCase):
    def run_consumer(self, payloads, failure=None, rowcount=1):
        client, connection, dlq = Mock(), Mock(), Mock()
        context = MagicMock()
        context.__enter__.return_value = connection
        context.__exit__.return_value = False
        handlers, operations, parameters = {}, [], []
        pending = iter(enumerate(payloads))
        def poll(timeout):
            item = next(pending, None)
            if item is None:
                handlers[signal.SIGTERM](signal.SIGTERM, None)
                return None
            offset, payload = item
            return SimpleNamespace(error=lambda:None, value=lambda:payload,
                topic=lambda:'application-logs', partition=lambda:0, offset=lambda:offset)
        client.poll.side_effect = poll
        def execute(sql, values):
            operations.append('insert')
            parameters.append(values)
            if failure == 'insert':
                raise psycopg.OperationalError('insert failed: password=private-test-marker')
            return SimpleNamespace(rowcount=rowcount)
        def db_commit():
            operations.append('db_commit')
            if failure == 'db_commit':
                raise psycopg.OperationalError('commit failed')
        def kafka_commit(**kwargs):
            operations.append('kafka_commit')
            if failure == 'kafka_commit':
                raise KafkaException('offset commit failed')
        connection.execute.side_effect = execute
        connection.commit.side_effect = db_commit
        client.commit.side_effect = kafka_commit
        def publish(message, group_id, error):
            operations.append('dlq_publish')
            if failure == 'dlq':
                raise storage_consumer.DeadLetterPublishError('DLQ unavailable')
            operations.append('dlq_ack')
        dlq.publish.side_effect = publish
        output, errors = StringIO(), StringIO()
        with patch.object(storage_consumer, 'Consumer', return_value=client) as factory, \
             patch.object(storage_consumer, 'DeadLetterPublisher', return_value=dlq), \
             patch.object(storage_consumer.psycopg, 'connect', return_value=context), \
             patch.object(storage_consumer.signal, 'signal', side_effect=lambda number, handler:handlers.update({number:handler})), \
             patch.object(storage_consumer, 'database_options', return_value={'conninfo': 'postgresql://test/test'}), \
             patch('sys.argv', ['storage_consumer']), \
             redirect_stdout(output), redirect_stderr(errors):
            status = storage_consumer.main()
        client.close.assert_called_once()
        context.__exit__.assert_called_once()
        self.assertFalse(factory.call_args.args[0]['enable.auto.commit'])
        self.assertFalse(factory.call_args.args[0]['enable.auto.offset.store'])
        return SimpleNamespace(status=status, client=client, connection=connection,
            operations=operations, parameters=parameters, output=output.getvalue(), errors=errors.getvalue(), dlq=dlq)

    def test_insert_then_database_commit_then_kafka_commit(self):
        result = self.run_consumer([json.dumps(valid_event()).encode()])
        self.assertEqual(result.status, 0)
        self.assertEqual(result.operations, ['insert', 'db_commit', 'kafka_commit'])
        event = valid_event()
        self.assertEqual(result.parameters[0], (event['event_id'], event['timestamp'], event['service'],
            event['instance_id'], event['level'], event['message'], 'application-logs', 0, 0))
        self.assertFalse(result.client.commit.call_args.kwargs['asynchronous'])

    def test_insert_failure_does_not_commit_kafka(self):
        result = self.run_consumer([json.dumps(valid_event()).encode()], failure='insert')
        self.assertEqual(result.status, 1)
        self.assertNotIn('private-test-marker', result.errors)
        result.connection.commit.assert_not_called()
        result.client.commit.assert_not_called()

    def test_database_commit_failure_does_not_commit_kafka(self):
        result = self.run_consumer([json.dumps(valid_event()).encode()], failure='db_commit')
        self.assertEqual(result.status, 1)
        self.assertEqual(result.operations, ['insert', 'db_commit'])
        result.client.commit.assert_not_called()

    def test_existing_event_can_advance_offset_after_db_transaction(self):
        result = self.run_consumer([json.dumps(valid_event()).encode()], rowcount=0)
        self.assertEqual(result.status, 0)
        self.assertEqual(result.operations, ['insert', 'db_commit', 'kafka_commit'])
        self.assertIn('Already stored', result.output)

    def test_kafka_commit_failure_stops_after_database_commit(self):
        result = self.run_consumer([json.dumps(valid_event()).encode()], failure='kafka_commit')
        self.assertEqual(result.status, 1)
        self.assertEqual(result.operations, ['insert', 'db_commit', 'kafka_commit'])

    def test_invalid_records_reach_dlq_before_commit_without_database_writes(self):
        malformed = valid_event()
        malformed['level'] = 'BAD'
        for payload in (b'bad json', b'\xff', b'null', b'[]', b'{}', None, json.dumps(malformed).encode()):
            with self.subTest(payload=payload):
                result = self.run_consumer([payload])
                self.assertEqual(result.status, 0)
                result.connection.execute.assert_not_called()
                result.connection.commit.assert_not_called()
                result.client.commit.assert_called_once()
                result.dlq.publish.assert_called_once()
                self.assertEqual(result.operations, ['dlq_publish', 'dlq_ack', 'kafka_commit'])
                self.assertFalse(result.client.commit.call_args.kwargs['asynchronous'])
                self.assertIn('WARNING: invalid event', result.errors)
                self.assertIn('topic=application-logs partition=0 offset=0', result.errors)

    def test_valid_invalid_valid_stores_both_valid_records_and_commits_all(self):
        first = valid_event()
        last = dict(first, event_id='a25672ec-127c-4c3f-bf04-7bb269c62d32')
        result = self.run_consumer([json.dumps(first).encode(), b'{}', json.dumps(last).encode()])
        self.assertEqual(result.status, 0)
        self.assertEqual(result.connection.execute.call_count, 2)
        self.assertEqual(result.connection.commit.call_count, 2)
        self.assertEqual([values[-1] for values in result.parameters], [0, 2])
        self.assertEqual([call.kwargs['message'].offset() for call in result.client.commit.call_args_list], [0, 1, 2])
        self.assertIn('offset=1', result.errors)

    def test_invalid_record_commit_failure_stops_before_later_record(self):
        result = self.run_consumer([b'{}', json.dumps(valid_event()).encode()], failure='kafka_commit')
        self.assertEqual(result.status, 1)
        result.connection.execute.assert_not_called()
        result.client.commit.assert_called_once()
        result.client.poll.assert_called_once()
        self.assertIn('WARNING: invalid event', result.errors)

    def test_dlq_failure_does_not_commit_or_process_later_record(self):
        result = self.run_consumer([b'{}', json.dumps(valid_event()).encode()], failure='dlq')
        self.assertEqual(result.status, 1)
        self.assertEqual(result.operations, ['dlq_publish'])
        result.connection.execute.assert_not_called()
        result.client.commit.assert_not_called()
        result.client.poll.assert_called_once()

    def test_unavailable_database_exits_before_starting_kafka_consumer(self):
        with patch.object(storage_consumer.psycopg, 'connect', side_effect=psycopg.OperationalError('unavailable')), \
             patch.object(storage_consumer, 'Consumer') as factory, patch.object(storage_consumer.signal, 'signal'), \
             patch.object(storage_consumer, 'database_options', return_value={'conninfo': 'postgresql://test/test'}), \
             patch('sys.argv', ['storage_consumer']), redirect_stderr(StringIO()):
            self.assertEqual(storage_consumer.main(), 1)
        factory.assert_not_called()
