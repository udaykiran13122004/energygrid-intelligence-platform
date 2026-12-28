"""Deterministic daily incremental execution planning."""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import re


PIPELINE_KEY = "energygrid_incremental_pipeline"

STREAM_KEY = "end_to_end_coverage"

PARTITION_KEY = "daily"

CONTRACT_VERSION = 1


def parse_day(value):
    """Require a canonical ISO calendar date."""

    if not isinstance(value, str):
        raise ValueError("Date must be a string.")

    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError("Date must use YYYY-MM-DD format.")

    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError("Invalid calendar date.") from None


def encode_position(next_window_start):
    """Encode the next unprocessed UTC calendar day."""

    if type(next_window_start) is not date:
        raise ValueError("Checkpoint requires a calendar date.")

    return {
        "version": CONTRACT_VERSION,
        "next_window_start": next_window_start.isoformat(),
    }


def decode_position(position):
    """Validate a persisted incremental checkpoint."""

    if not isinstance(position, dict):
        raise ValueError("Checkpoint must be an object.")

    if set(position) != {
        "version",
        "next_window_start",
    }:
        raise ValueError("Invalid checkpoint fields.")

    if (
        type(position["version"]) is not int
        or position["version"] != CONTRACT_VERSION
    ):
        raise ValueError("Unsupported checkpoint version.")

    return parse_day(position["next_window_start"])


@dataclass(frozen=True, slots=True)
class IncrementalBatch:

    start: date
    end: date

    def __post_init__(self):

        if type(self.start) is not date:
            raise ValueError("Invalid batch start.")

        if type(self.end) is not date:
            raise ValueError("Invalid batch end.")

        if self.end - self.start != timedelta(days=1):
            raise ValueError("Batch must span exactly one day.")

    @property
    def batch_key(self):

        return (
            f"{PIPELINE_KEY}:"
            f"{self.start.isoformat()}:"
            f"{self.end.isoformat()}"
        )

    @property
    def window_start(self):

        return datetime.combine(
            self.start,
            time.min,
            tzinfo=timezone.utc,
        )

    @property
    def window_end(self):

        return datetime.combine(
            self.end,
            time.min,
            tzinfo=timezone.utc,
        )

    @property
    def next_position(self):

        return encode_position(self.end)


def plan_next_batch(
    bootstrap_start,
    available_end,
    checkpoint_position=None,
):
    """Plan one day without modifying persisted state.

    available_end is exclusive and must be validated
    by the calling application against source availability.
    """

    bootstrap = parse_day(bootstrap_start)
    upper_bound = parse_day(available_end)

    if upper_bound < bootstrap:
        raise ValueError("Availability precedes bootstrap.")

    if checkpoint_position is None:

        start = bootstrap

    else:

        start = decode_position(checkpoint_position)

    if start < bootstrap:

        raise ValueError("Checkpoint precedes bootstrap.")

    if start > upper_bound:

        raise ValueError("Checkpoint exceeds availability.")

    if start == upper_bound:

        return None

    return IncrementalBatch(
        start=start,
        end=start + timedelta(days=1),
    )
