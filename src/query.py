"""Query stored logs by service and severity, newest event first (JSON Lines)."""

import argparse
import json
import sys

import psycopg
from psycopg.rows import dict_row

from src.config import ConfigurationError, database_options
from src.events import LEVELS


def fetch_logs(connection, service=None, level=None, limit=10):
    conditions = []
    values = []
    if service is not None:
        conditions.append('service = %s')
        values.append(service)
    if level is not None:
        conditions.append('level = %s')
        values.append(level)
    statement = '''
        SELECT event_id, event_timestamp, service, instance_id, level, message,
               kafka_topic, kafka_partition, kafka_offset, ingested_at
        FROM logs
    '''
    if conditions:
        statement += ' WHERE ' + ' AND '.join(conditions)
    statement += ' ORDER BY event_timestamp DESC, event_id DESC LIMIT %s'
    values.append(limit)
    return connection.execute(statement, values).fetchall()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--service', help='Exact service name, such as orders or payments')
    parser.add_argument('--level', type=str.upper, choices=LEVELS, help='Exact severity (case-insensitive)')
    parser.add_argument('--limit', type=int, default=10, help='Maximum results (positive integer; default: 10)')
    args = parser.parse_args()
    if args.limit < 1:
        parser.error('--limit must be a positive integer')
    if args.service is not None and not args.service.strip():
        parser.error('--service must not be blank')
    try:
        options = database_options()
    except ConfigurationError as exc:
        parser.error(str(exc))

    try:
        with psycopg.connect(**options, connect_timeout=5, row_factory=dict_row) as connection:
            rows = fetch_logs(connection, args.service, args.level, args.limit)
        for row in rows:
            print(json.dumps(row, default=str, ensure_ascii=False))
        if not rows:
            print('No logs found.', file=sys.stderr)
    except psycopg.Error as exc:
        # Connection strings and raw driver messages can contain private values.
        print(f'Database query failed ({type(exc).__name__}, SQLSTATE={exc.sqlstate or "unavailable"}).',
              file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
