import base64
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from confluent_kafka import KafkaException

from src import dead_letter


class DeadLetterTests(unittest.TestCase):
    def message(self, value=b'\xffinvalid', key=b'\x00key'):
        return SimpleNamespace(topic=lambda:'application-logs', partition=lambda:1,
            offset=lambda:42, value=lambda:value, key=lambda:key)

    def client(self, report=None, pending=0, callback=True):
        client = Mock()
        callbacks = []
        client.produce.side_effect = lambda *args, **kwargs:callbacks.append(kwargs['on_delivery'])
        def flush(timeout):
            if callback:
                callbacks[-1](report, None)
            return pending
        client.flush.side_effect = flush
        return client

    def test_preserves_source_group_error_and_binary_bytes(self):
        client = self.client()
        with patch.object(dead_letter,'Producer',return_value=client) as factory:
            publisher=dead_letter.DeadLetterPublisher('broker:9092')
            factory.assert_not_called()
            publisher.publish(self.message(),'storage',ValueError('bad input'))
        configuration=factory.call_args.args[0]
        self.assertEqual(configuration['acks'],'all')
        args,kwargs=client.produce.call_args
        self.assertEqual(args,('application-logs-dlq',))
        record=json.loads(kwargs['value'])
        self.assertEqual((record['source_topic'],record['source_partition'],record['source_offset']),('application-logs',1,42))
        self.assertEqual(record['consumer_group'],'storage')
        self.assertEqual(record['error_type'],'ValueError')
        self.assertEqual(record['error'],'bad input')
        self.assertEqual(base64.b64decode(record['raw_value_base64']),b'\xffinvalid')
        self.assertEqual(base64.b64decode(record['raw_key_base64']),b'\x00key')
        self.assertEqual(json.loads(kwargs['key']),['storage','application-logs',1,42])
        client.flush.assert_called_once_with(timeout=12)

    def test_null_and_empty_bytes_remain_distinct(self):
        for value in (None,b''):
            with self.subTest(value=value):
                client=self.client()
                with patch.object(dead_letter,'Producer',return_value=client):
                    dead_letter.DeadLetterPublisher('broker').publish(self.message(value,value),'group',ValueError('bad'))
                record=json.loads(client.produce.call_args.kwargs['value'])
                self.assertEqual(record['raw_value_base64'],None if value is None else '')
                self.assertEqual(record['raw_key_base64'],None if value is None else '')

    def test_retry_key_is_stable_but_different_groups_have_different_keys(self):
        client=self.client()
        with patch.object(dead_letter,'Producer',return_value=client) as factory:
            publisher=dead_letter.DeadLetterPublisher('broker')
            for group in ('storage','storage','monitor'):
                publisher.publish(self.message(),group,ValueError('bad'))
            factory.assert_called_once()
        keys=[call.kwargs['key'] for call in client.produce.call_args_list]
        self.assertEqual(keys[0],keys[1])
        self.assertNotEqual(keys[0],keys[2])

    def test_delivery_callback_error_fails(self):
        client=self.client(report='broker rejected record')
        with patch.object(dead_letter,'Producer',return_value=client):
            with self.assertRaises(dead_letter.DeadLetterPublishError):
                dead_letter.DeadLetterPublisher('broker').publish(self.message(),'group',ValueError('bad'))

    def test_pending_or_missing_delivery_report_fails(self):
        for pending,callback in ((1,False),(0,False)):
            with self.subTest(pending=pending),patch.object(dead_letter,'Producer',return_value=self.client(pending=pending,callback=callback)):
                with self.assertRaises(dead_letter.DeadLetterPublishError):
                    dead_letter.DeadLetterPublisher('broker').publish(self.message(),'group',ValueError('bad'))

    def test_enqueue_and_flush_errors_fail(self):
        for failure in (BufferError('queue full'),KafkaException('broker error')):
            client=self.client()
            client.produce.side_effect=failure
            with self.subTest(failure=type(failure)),patch.object(dead_letter,'Producer',return_value=client):
                with self.assertRaises(dead_letter.DeadLetterPublishError):
                    dead_letter.DeadLetterPublisher('broker').publish(self.message(),'group',ValueError('bad'))
        client=self.client()
        client.flush.side_effect=KafkaException('flush failed')
        with patch.object(dead_letter,'Producer',return_value=client):
            with self.assertRaises(dead_letter.DeadLetterPublishError):
                dead_letter.DeadLetterPublisher('broker').publish(self.message(),'group',ValueError('bad'))
