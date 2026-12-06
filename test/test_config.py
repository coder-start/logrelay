from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from src.config import ConfigurationError, database_options


class ConfigurationTests(unittest.TestCase):
    def options(self, content='', environment=None):
        with TemporaryDirectory() as directory:
            path = Path(directory) / '.env'
            path.write_text(content)
            with patch.dict('os.environ', environment or {}, clear=True):
                return database_options(path)

    def test_reads_local_password_literally(self):
        result = self.options('POSTGRES_PASSWORD="test-${UNSET}-value"\nPOSTGRES_PORT=5433\n')
        self.assertEqual(result['password'], 'test-${UNSET}-value')
        self.assertEqual(result['port'], 5433)

    def test_environment_overrides_local_settings(self):
        result = self.options('POSTGRES_PASSWORD=local-test-value\n', {'POSTGRES_PASSWORD':'environment-test-value'})
        self.assertEqual(result['password'], 'environment-test-value')

    def test_database_url_can_be_supplied_by_environment(self):
        self.assertEqual(self.options(environment={'DATABASE_URL':'postgresql://test/test'}), {'conninfo':'postgresql://test/test'})

    def test_missing_or_blank_password_fails_without_value_echo(self):
        for content in ('', 'POSTGRES_PASSWORD=\n'):
            with self.subTest(content=content), self.assertRaises(ConfigurationError):
                self.options(content)

    def test_bad_port_error_does_not_echo_its_value(self):
        for port in ('private-test-marker', '0', '65536'):
            with self.subTest(port=port):
                with self.assertRaises(ConfigurationError) as error:
                    self.options(f'POSTGRES_PASSWORD=test-only\nPOSTGRES_PORT={port}\n')
                self.assertNotIn(port, str(error.exception))
