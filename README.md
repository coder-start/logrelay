# LogRelay

Orders/payments producers publish structured logs to Kafka. A consumer validates
them, stores them in PostgreSQL, then commits its Kafka offsets.

## Local setup

Start Rancher Desktop or another Docker-compatible engine. On this laptop:

```bash
export PATH="$HOME/.rd/bin:$PATH"
```

From the project root, install dependencies, copy the configuration template,
and fill in a private `POSTGRES_PASSWORD` in `.env`:

```bash
venv/bin/python -m pip install -r requirements.txt
cp .env.example .env
# Edit .env and set POSTGRES_PASSWORD before continuing.
docker compose up -d --wait kafka postgres
docker compose run --rm kafka-init
```

The Compose setup uses:

- `apache/kafka:4.1.2`: one combined KRaft broker/controller, two partitions in
  `application-logs`, replication factor 1. Host endpoint `127.0.0.1:9092`;
  Docker-network endpoint `kafka:19092`.
- `postgres:18.7`: database/user default to `logrelay`; the password comes from
  the ignored `.env` file or environment. Host endpoint `127.0.0.1:5433`; Docker-network endpoint
  `postgres:5432`. Port 5433 avoids this laptop's existing database on port 5432.
- Named volumes preserve broker and database data across container recreation
  and `docker compose down`. PostgreSQL 18 mounts at `/var/lib/postgresql`.

Inspect services and the logs table:

```bash
docker compose ps
docker compose exec postgres psql -U logrelay -d logrelay -c '\d logs'
```

`sql/001_create_logs.sql` runs only when the PostgreSQL data volume is first
initialized. Editing it and restarting does not migrate an existing database.
Use separate migrations for future schema changes.

## Generate and store logs

Start the consumer:

```bash
venv/bin/python -m src.storage_consumer
```

The consumer automatically reads the project-root `.env` file. Shell/deployment
environment variables take precedence. Database settings are `POSTGRES_HOST`,
`POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD`. A deployment
may instead supply `DATABASE_URL` through its environment. The consumer no longer
accepts a password-bearing `--database-url` argument. Connection details and raw
database error messages are not printed.

Commit `.env.example`, which contains no password. Never commit `.env`, its local
variants, virtualenvs, or generated logs; `.gitignore` excludes them. This is local
configuration separation, not encryption or a replacement for deployment secret
management. Avoid sharing expanded `docker compose config` or container inspection
output because those can include environment values; `docker compose config --quiet`
validates configuration without displaying it.

Changing `.env` does not update an existing database role's password: the image's
initialization variables apply only to an empty data directory. Update the role
and local configuration together when rotating credentials. Existing volumes
must be preserved.

In separate terminals, generate two overlapping streams:

```bash
venv/bin/python -m src.producer --service orders --count 20 --interval 0.2 --seed 42
```

```bash
venv/bin/python -m src.producer --service payments --count 20 --interval 0.2 --seed 7
```

Every event has a fresh UUID and UTC timestamp. Without `--message`, generators
sample INFO/WARNING/ERROR messages for orders or payments; other services use a
generic INFO sample. `--seed` repeats sample choices, not IDs or timestamps.
`--instance-id` defaults to `<service>-1`. Use `--message` for fixed text (INFO by
default) and `--level` to override severity. Defaults remain one event, no interval.

Query recent logs:

```bash
docker compose exec postgres psql -U logrelay -d logrelay -c \
  'SELECT event_timestamp, service, level, message, kafka_partition, kafka_offset FROM logs ORDER BY ingested_at DESC LIMIT 10;'
```

## Database writes and Kafka offsets

The consumer processes one record at a time:

1. Decode and validate the event.
2. Execute a parameterized INSERT into `logs`.
3. Commit the PostgreSQL transaction.
4. Synchronously commit the Kafka offset for that record.

Database insert or commit failures stop the consumer without advancing that
record's Kafka offset. The connection context rolls back uncommitted changes.
A Kafka commit failure also stops processing; the already-committed database row
can be seen again on restart.

`event_id` is the primary key. `ON CONFLICT (event_id) DO NOTHING` keeps the first
stored row and lets duplicate deliveries advance their offsets after a successful
DB transaction. Reusing an event ID for different content does not overwrite it.
The unique `(kafka_topic, kafka_partition, kafka_offset)` constraint separately
rejects a different event claiming an existing Kafka position; this is an error,
not silently ignored.

This is at-least-once delivery with deduplicated database storage, not a distributed
transaction between Kafka and PostgreSQL. The Kafka coordinates assume one
cluster and the current topic lifetime.

The new default consumer group is `logrelay-postgres`. This avoids inheriting
`logrelay-dev` offsets from the earlier file consumer. It reads retained history
on first use; events already expired from Kafka cannot be recovered. The consumer
no longer writes JSONL files or accepts `--output`; earlier files remain untouched.

Press Ctrl+C or send SIGTERM to finish the current record and close cleanly.

## Multiple consumers and replay

Two consumers in the same group share partitions:

```bash
# Terminal A
venv/bin/python -m src.storage_consumer --group-id logrelay-storage-demo
# Terminal B
venv/bin/python -m src.storage_consumer --group-id logrelay-storage-demo
```

With two partitions, each member can own one. The producer key is
`service:instance_id`; with our client, `orders:orders-1` mapped to partition 1
and `payments:payments-1` to partition 0. Different keys may share a partition,
so equal record counts are not guaranteed. Ordering is per partition.

A new consumer group replays retained records; existing event IDs are skipped:

```bash
venv/bin/python -m src.storage_consumer --group-id logrelay-postgres-replay-1
```

`auto.offset.reset=earliest` applies only when there is no valid committed offset.
It does not rewind an existing group. The topic began with one partition and was
increased to two with `kafka-topics.sh --alter --partitions 2`. The initializer's
`--if-not-exists` does not resize existing topics. `KAFKA_NUM_PARTITIONS: 1` is
only the broker default for topics without an explicit count. Partition counts
cannot be reduced in place, and increasing them can change future key routing.

## Event contract and tests

`src/events.py` validates both published and consumed events. Payloads contain
exactly six fields:

| Field | Rule |
|---|---|
| `event_id` | UUID string |
| `timestamp` | ISO 8601 datetime with timezone |
| `service`, `instance_id` | Start with letter/digit; remaining characters can include `.`, `_`, `-` |
| `level` | DEBUG, INFO, WARNING, ERROR, CRITICAL |
| `message` | Nonempty, non-whitespace string |

Invalid records produce a warning with group/topic/partition/offset and reason.
Both consumers synchronously commit that invalid record's offset and continue,
without storing it in PostgreSQL or printing an alert. Restarting the same group
resumes after skipped records. Dead-letter preservation is a later step.

```bash
venv/bin/python -B -m unittest discover -s test -v
```

The unit tests mock Kafka and PostgreSQL; they need no running services. They
check validation, generation, DB-before-Kafka commit ordering, and failure paths.

Stop containers without deleting persistent data:

```bash
docker compose down
```

## Query CLI (Day 3)

Use the same private `.env` configuration as the consumer. No Kafka connection
or running consumer is needed to query rows already stored in PostgreSQL.

```bash
# Latest 10 events by event time
venv/bin/python -m src.query

# Payments errors, at most 5 results
venv/bin/python -m src.query --service payments --level ERROR --limit 5

# Filter independently by service or level
venv/bin/python -m src.query --service orders --limit 20
venv/bin/python -m src.query --level warning --limit 10
```

Service filtering is an exact, case-sensitive match. Levels are case-insensitive
on the CLI and matched exactly (ERROR does not include CRITICAL). Filters combine
with AND. The limit must be positive and defaults to 10. Results are ordered by
`event_timestamp DESC`, with event ID as a deterministic tie-breaker; this is
producer event time, not database ingestion time.

Output is one JSON object per line, including event fields, Kafka coordinates,
and ingestion time. No matches produce empty stdout, a message on stderr, and
exit status 0. Argument/configuration errors exit with 2; database errors exit
with 1 without printing raw connection details. Query values are parameterized.

## Day 4: prove crash recovery and deduplication

Start the local Kafka and PostgreSQL services, then run:

```bash
venv/bin/python -m scripts.verify_recovery
```

This integration experiment uses the actual producer, consumer, Kafka broker,
and PostgreSQL database. It creates a unique one-partition test topic and consumer
group, so existing `application-logs` consumers and their offsets are untouched.
It reads the same private database configuration as the application.

1. Produce one event at partition 0, offset 0.
2. Run the consumer in a child process. A test-only wrapper intercepts its Kafka
   commit call, which occurs after the PostgreSQL transaction commits, and sends
   SIGKILL to that child. This deliberately bypasses graceful shutdown.
3. Verify PostgreSQL contains one row while the consumer group has no committed
   offset. Kafka reports a negative sentinel for this missing position.
4. Restart the unmodified consumer with the same group. It rereads offset 0,
   ignores the existing event ID, and commits next offset 1.
5. Verify the database still has exactly one row with its original `ingested_at`.

| Point | Database rows for the test topic | Committed next offset |
|---|---:|---|
| After the injected crash | 1 | None |
| After restart/redelivery | 1 | 1 |

A JSON summary and child-process traces are saved under ignored
`logs/recovery-<run-id>/`. The script stops its child processes and removes its
test topic and database rows; evidence files remain. A crash may temporarily
leave a group member registered. The fault-injected child uses a six-second
session timeout to keep this local experiment short; production configuration
is unchanged.

The result demonstrates at-least-once Kafka delivery with idempotent database
inserts. It does not guarantee exactly-once execution for arbitrary external
side effects. Existing unit tests cover insert/DB commit failures leaving Kafka
offsets uncommitted. Run them separately with:

```bash
venv/bin/python -B -m unittest discover -s test -v
```

## Day 5: independent error monitoring

Run the storage consumer and error monitor in separate terminals:

```bash
# Terminal 1: every valid event goes to PostgreSQL
venv/bin/python -m src.storage_consumer
```

```bash
# Terminal 2: alerts for ERROR events only
venv/bin/python -m src.error_monitor
```

Both subscribe to `application-logs` but use independent groups:
`logrelay-postgres` for storage and `logrelay-error-monitor` for monitoring.
Do not give the monitor the storage group's ID: members of one group share
partitions instead of independently reading the stream. The monitor has no
database dependency and can run while PostgreSQL/storage is unavailable.

Generate INFO and ERROR records:

```bash
venv/bin/python -m src.producer --service orders --level INFO --message "Order created"
venv/bin/python -m src.producer --service payments --level ERROR --message "Payment provider timed out"
```

The monitor writes one `ALERT {json}` line to stdout per ERROR event, including
its ID, timestamp, service, instance, severity, and message. Startup/shutdown
and error messages go to stderr. Embedded message newlines are JSON-escaped.
CRITICAL and other non-ERROR levels do not alert in this version.

Every valid event advances the monitor's offset after processing, including
non-error events that are deliberately ignored. ERROR offsets are committed
synchronously only after the alert has been printed and stdout flushed. Output
and Kafka commits are not atomic: a crash can cause an alert to repeat, and
terminal output is not durable notification storage.

The first run reads retained history (`earliest`); restarts resume from this
group's committed offsets. Old ERROR events can therefore alert on first use.
SIGINT/SIGTERM finish the current iteration before closing. Invalid events are
warned about, committed, and skipped, matching the storage consumer's behavior.

Connection, topic, and group may be overridden with `--bootstrap-servers`,
`--topic`, and `--group-id`. Separate groups let storage and monitoring stop,
restart, and catch up independently. Dead-letter handling remains a later step.

## Day 6: warn and skip invalid records (before DLQ)

Decoding and event-contract errors are handled inside each consumer loop:
print a warning to stderr, synchronously commit that record's next offset,
and continue. Valid records after the bad input can now be processed.
Malformed JSON, invalid UTF-8, null values, and invalid event fields all use this
policy. Rejected records are not stored separately and do not produce alerts.
They remain in the source Kafka topic only until normal retention removes them;
replaying them requires a new group or explicitly resetting offsets.

Only bad-input errors are skipped. Database failures, alert-output failures,
warning-output failures, Kafka fetch errors, and offset-commit failures still stop
processing. In particular, a failed commit while skipping a bad record must stop
before the next record is processed. Valid storage records retain the original
DB-commit-before-Kafka-commit sequence. No dead-letter topic is added yet.
