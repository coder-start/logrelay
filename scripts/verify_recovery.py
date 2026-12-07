"""Prove crash redelivery and database deduplication against local Kafka/PostgreSQL.

Run from the project root: venv/bin/python -m scripts.verify_recovery
Only the consumer child is killed. Its topic, group, and event are unique to this run.
"""

import argparse
import json
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from uuid import UUID, uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg

from src.config import ConfigurationError, database_options

ROOT = Path(__file__).resolve().parents[1]

# Wrap only this test child: normal polling/DB writes use the real application.
# Its commit() is reached only after the application's PostgreSQL commit returns.
CRASH_CHILD = '''
import os
import signal
from src import storage_consumer

RealConsumer = storage_consumer.Consumer

class CrashBeforeOffsetCommit:
    def __init__(self, configuration):
        configuration = dict(configuration)
        # Short test-only session expiry avoids waiting 45 seconds after SIGKILL.
        configuration.update({'session.timeout.ms': 6000, 'heartbeat.interval.ms': 2000})
        self.client = RealConsumer(configuration)

    def __getattr__(self, name):
        return getattr(self.client, name)

    def commit(self, *args, **kwargs):
        print('FAULT: PostgreSQL committed; sending SIGKILL before Kafka offset commit.', flush=True)
        os.kill(os.getpid(), signal.SIGKILL)

storage_consumer.Consumer = CrashBeforeOffsetCommit
raise SystemExit(storage_consumer.main())
'''


def committed_offset(bootstrap_servers, group, topic):
    observer = Consumer({'bootstrap.servers': bootstrap_servers, 'group.id': group,
                         'enable.auto.commit': False})
    try:
        return observer.committed([TopicPartition(topic, 0)], timeout=5)[0].offset
    finally:
        observer.close()


def stop_child(process):
    if process is not None and process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap-servers', default='127.0.0.1:9092')
    args = parser.parse_args()
    try:
        options = database_options()
    except ConfigurationError as exc:
        parser.error(str(exc))

    run = uuid4().hex[:12]
    topic = f'logrelay-recovery-{run}'
    group = f'logrelay-recovery-{run}'
    folder = ROOT / 'logs' / f'recovery-{run}'
    folder.mkdir(parents=True)
    admin = AdminClient({'bootstrap.servers': args.bootstrap_servers})
    created = False
    succeeded = False
    crashed = restarted = None
    try:
        # Fail before creating Kafka fixtures if the database isn't reachable.
        with psycopg.connect(**options, connect_timeout=5) as db:
            db.execute('SELECT event_id FROM logs LIMIT 0')
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)],
                            request_timeout=10)[topic].result(timeout=15)
        created = True
        produced = subprocess.run(
            [sys.executable, '-B', '-m', 'src.producer', '--bootstrap-servers',
             args.bootstrap_servers, '--topic', topic, '--message', 'Crash recovery demonstration'],
            cwd=ROOT, capture_output=True, text=True, timeout=20,
        )
        if produced.returncode != 0:
            raise RuntimeError('Test producer failed to deliver its event')
        match = re.search(r'event_id=([^ ]+) .*partition=0 offset=(\d+)', produced.stdout)
        if match is None or int(match[2]) != 0:
            raise RuntimeError('Expected one acknowledged record at partition 0, offset 0')
        event_id = UUID(match[1])
        consumer_args = ['--bootstrap-servers', args.bootstrap_servers,
                         '--topic', topic, '--group-id', group]
        with (folder / 'crashed-consumer.txt').open('w') as trace:
            crashed = subprocess.Popen([sys.executable, '-B', '-c', CRASH_CHILD, *consumer_args],
                                       cwd=ROOT, stdout=trace, stderr=subprocess.STDOUT)
            if crashed.wait(timeout=45) != -signal.SIGKILL:
                raise RuntimeError('Consumer did not reach the injected SIGKILL; inspect its trace')

        with psycopg.connect(**options, connect_timeout=5) as db:
            before = db.execute(
                'SELECT event_id, ingested_at FROM logs WHERE kafka_topic=%s', (topic,)
            ).fetchall()
        before_offset = committed_offset(args.bootstrap_servers, group, topic)
        if len(before) != 1 or before[0][0] != event_id or before_offset >= 0:
            raise RuntimeError('Expected one durable row and no committed Kafka offset after the crash')
        print('PASS: SIGKILL after DB commit left one durable row and no committed Kafka offset.', flush=True)

        with (folder / 'restarted-consumer.txt').open('w') as trace:
            restarted = subprocess.Popen([sys.executable, '-B', '-m', 'src.storage_consumer', *consumer_args],
                                         cwd=ROOT, stdout=trace, stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                if restarted.poll() is not None:
                    raise RuntimeError('Restarted consumer exited early; inspect its trace')
                after_offset = committed_offset(args.bootstrap_servers, group, topic)
                if after_offset == 1:
                    break
                time.sleep(0.2)
            else:
                raise RuntimeError('Timed out waiting for offset 1 after recovery')
            stop_child(restarted)
            if restarted.returncode != 0:
                raise RuntimeError('Recovered consumer did not shut down cleanly')

        with psycopg.connect(**options, connect_timeout=5) as db:
            after = db.execute(
                'SELECT event_id, ingested_at FROM logs WHERE kafka_topic=%s', (topic,)
            ).fetchall()
        if after != before:
            raise RuntimeError('Recovery changed or duplicated the original database row')
        if 'Already stored' not in (folder / 'restarted-consumer.txt').read_text():
            raise RuntimeError('Expected evidence of duplicate-event handling in the restarted consumer')
        summary = {
            'topic': topic, 'group': group, 'event_id': str(event_id),
            'crash_signal': 'SIGKILL',
            'after_crash': {'database_rows': 1, 'committed_offset': before_offset},
            'after_restart': {'database_rows': 1, 'committed_offset': after_offset},
            'original_ingested_at_preserved': True,
        }
        (folder / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
        print('PASS: restart redelivered offset 0, kept the original row, and committed next offset 1.', flush=True)
        print(f'Evidence: {folder / "summary.json"}', flush=True)
        succeeded = True
    except psycopg.Error as exc:
        print(f'Recovery check failed: database error ({type(exc).__name__}); check local configuration/services.', file=sys.stderr)
    except (KafkaException, RuntimeError, subprocess.TimeoutExpired, TimeoutError, OSError) as exc:
        print(f'Recovery check failed ({type(exc).__name__}): {exc}', file=sys.stderr)
    finally:
        stop_child(crashed)
        stop_child(restarted)
        if created:
            # Only this run's isolated fixtures are removed; real application logs remain.
            try:
                with psycopg.connect(**options, connect_timeout=5) as db:
                    db.execute('DELETE FROM logs WHERE kafka_topic=%s', (topic,))
            except psycopg.Error as exc:
                succeeded = False
                print(f'Database fixture cleanup failed ({type(exc).__name__}) for topic {topic}.', file=sys.stderr)
            try:
                admin.delete_topics([topic], request_timeout=10)[topic].result(timeout=15)
            except (KafkaException, TimeoutError) as exc:
                succeeded = False
                print(f'Kafka fixture cleanup failed ({type(exc).__name__}) for topic {topic}.', file=sys.stderr)
            if succeeded:
                print('Removed the isolated test topic and its database rows; evidence files retained.', flush=True)
    return 0 if succeeded else 1


if __name__ == '__main__':
    raise SystemExit(main())
