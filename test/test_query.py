from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from io import StringIO
import json
import unittest
from unittest.mock import MagicMock, patch
from uuid import UUID

import psycopg

from src import query
from src.config import ConfigurationError


class QueryTests(unittest.TestCase):
    def run_query(self, flags=(), rows=None, failure=None):
        connection = MagicMock()
        connection.execute.return_value.fetchall.return_value = rows or []
        connection.execute.side_effect = failure
        context = MagicMock()
        context.__enter__.return_value = connection
        context.__exit__.return_value = False
        output, errors = StringIO(), StringIO()
        with patch.object(query, 'database_options', return_value={'conninfo':'postgresql://test/test'}), \
             patch.object(query.psycopg, 'connect', return_value=context), \
             patch('sys.argv', ['query', *flags]), redirect_stdout(output), redirect_stderr(errors):
            code = query.main()
        return code, connection, output.getvalue(), errors.getvalue()

    def test_default_limit_and_stable_newest_first_order(self):
        code, connection, _, _ = self.run_query()
        statement, values = connection.execute.call_args.args
        self.assertEqual(code, 0)
        self.assertEqual(values, [10])
        self.assertNotIn(' WHERE ', statement)
        self.assertIn('ORDER BY event_timestamp DESC, event_id DESC LIMIT %s', statement)

    def test_filters_are_combined_and_parameters_are_bound(self):
        for flags, expected, conditions in [
            (['--service','payments'], ['payments',10], ['service = %s']),
            (['--level','error'], ['ERROR',10], ['level = %s']),
            (['--service','orders','--level','WARNING','--limit','3'], ['orders','WARNING',3], ['service = %s AND level = %s']),
        ]:
            with self.subTest(flags=flags):
                code, connection, _, _ = self.run_query(flags)
                statement, values = connection.execute.call_args.args
                self.assertEqual(code, 0)
                self.assertEqual(values, expected)
                for condition in conditions:
                    self.assertIn(condition, statement)

    def test_service_is_never_interpolated_into_sql(self):
        service = "orders' OR 1=1 --"
        _, connection, _, _ = self.run_query(['--service',service])
        statement, values = connection.execute.call_args.args
        self.assertNotIn(service, statement)
        self.assertEqual(values, [service,10])

    def test_output_is_json_lines_with_datetime_and_uuid(self):
        row = {'event_id':UUID('a25672ec-127c-4c3f-bf04-7bb269c62d31'),
               'event_timestamp':datetime(2026,12,6,tzinfo=UTC), 'message':'Payment succeeded'}
        code, _, output, errors = self.run_query(rows=[row,row])
        self.assertEqual(code, 0)
        self.assertEqual(errors, '')
        lines = [json.loads(line) for line in output.splitlines()]
        self.assertEqual(len(lines), 2)
        self.assertEqual(lines[0]['event_id'],str(row['event_id']))
        self.assertIn('+00:00',lines[0]['event_timestamp'])

    def test_no_matches_is_success_with_empty_stdout(self):
        code, _, output, errors = self.run_query()
        self.assertEqual(code,0)
        self.assertEqual(output,'')
        self.assertIn('No logs found',errors)

    def test_invalid_arguments_fail_before_connecting(self):
        for flags in (['--limit','0'],['--limit','-1'],['--limit','oops'],['--level','BAD'],['--service',' ']):
            with self.subTest(flags=flags), patch.object(query.psycopg,'connect') as connect, \
                 patch('sys.argv',['query',*flags]), redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit) as error:
                    query.main()
                self.assertEqual(error.exception.code,2)
                connect.assert_not_called()

    def test_missing_configuration_is_reported_before_connecting(self):
        with patch.object(query,'database_options',side_effect=ConfigurationError('Missing configuration')), \
             patch.object(query.psycopg,'connect') as connect, patch('sys.argv',['query']), redirect_stderr(StringIO()):
            with self.assertRaises(SystemExit) as error:
                query.main()
            self.assertEqual(error.exception.code,2)
            connect.assert_not_called()

    def test_database_errors_do_not_leak_private_values(self):
        code, _, output, errors = self.run_query(failure=psycopg.OperationalError('password=private-test-marker'))
        self.assertEqual(code,1)
        self.assertEqual(output,'')
        self.assertIn('OperationalError',errors)
        self.assertNotIn('private-test-marker',errors)
