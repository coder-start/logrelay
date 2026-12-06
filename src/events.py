"""The shared contract for structured log events."""

from datetime import datetime
import re
from uuid import UUID

LEVELS = ('DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL')
FIELDS = {'event_id', 'timestamp', 'service', 'instance_id', 'level', 'message'}


class EventValidationError(ValueError):
    """A log does not match the event contract."""


def validate_event(event):
    """Return a valid event unchanged, or raise a readable validation error."""
    if not isinstance(event, dict):
        raise EventValidationError('event must be a JSON object')
    missing = FIELDS - event.keys()
    if missing:
        raise EventValidationError(f"missing fields: {', '.join(sorted(missing))}")
    unexpected = event.keys() - FIELDS
    if unexpected:
        raise EventValidationError(f"unexpected fields: {', '.join(sorted(unexpected))}")
    for field in sorted(FIELDS):
        if not isinstance(event[field], str) or not event[field].strip():
            raise EventValidationError(f'{field} must be a nonempty string')
    try:
        UUID(event['event_id'])
    except ValueError as exc:
        raise EventValidationError('event_id must be a UUID') from exc
    try:
        timestamp = datetime.fromisoformat(event['timestamp'])
    except ValueError as exc:
        raise EventValidationError('timestamp must be an ISO 8601 datetime') from exc
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise EventValidationError('timestamp must include a timezone')
    for field in ('service', 'instance_id'):
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', event[field]):
            raise EventValidationError(f'{field} must use letters, digits, dots, underscores, or hyphens')
    if event['level'] not in LEVELS:
        raise EventValidationError(f"level must be one of: {', '.join(LEVELS)}")
    return event
