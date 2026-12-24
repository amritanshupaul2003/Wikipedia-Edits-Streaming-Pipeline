"""Minimal Server-Sent Events parser."""

from collections.abc import Iterable, Iterator
from typing import NamedTuple


class Event(NamedTuple):
    id: str | None
    data: str


def parse_sse(lines: Iterable[bytes]) -> Iterator[Event]:
    """Yield an event at each blank line. Comments and other fields are ignored."""
    event_id, data = None, []
    for raw in lines:
        line = raw.decode("utf-8", errors="replace")
        if not line:
            if data:
                yield Event(event_id, "\n".join(data))
            event_id, data = None, []
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "id":
            event_id = value
        elif field == "data":
            data.append(value)
