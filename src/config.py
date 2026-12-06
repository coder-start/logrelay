"""Load local database settings without embedding credentials in source code."""

import os
from pathlib import Path

from dotenv import dotenv_values

ENV_FILE = Path(__file__).resolve().parents[1] / '.env'


class ConfigurationError(ValueError):
    """Required configuration is missing or invalid."""


def database_options(env_file=ENV_FILE):
    # Shell/deployment variables take precedence. Never expand password contents.
    settings = {**dotenv_values(env_file, interpolate=False), **os.environ}
    url = settings.get('DATABASE_URL')
    if url and url.strip():
        return {'conninfo': url}
    password = settings.get('POSTGRES_PASSWORD')
    if not password or not password.strip():
        raise ConfigurationError('Set POSTGRES_PASSWORD or DATABASE_URL in the environment or local .env file')
    try:
        port = int(settings.get('POSTGRES_PORT', '5433'))
    except (TypeError, ValueError):
        raise ConfigurationError('POSTGRES_PORT must be an integer between 1 and 65535') from None
    if not 1 <= port <= 65535:
        raise ConfigurationError('POSTGRES_PORT must be an integer between 1 and 65535')
    return {
        'host': settings.get('POSTGRES_HOST', '127.0.0.1'),
        'port': port,
        'dbname': settings.get('POSTGRES_DB', 'logrelay'),
        'user': settings.get('POSTGRES_USER', 'logrelay'),
        'password': password,
    }
