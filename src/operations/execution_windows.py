"""Bounded UTC execution windows and historical backfill planning."""

import json
import re

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone


DEFAULT_START = "2024-07-01"
DEFAULT_END = "2024-07-02"

MAX_BACKFILL_DAYS = 7


def parse_date(value):

    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}",
        value,
    ):

        raise ValueError("Expected YYYY-MM-DD date.")

    return date.fromisoformat(value)


@dataclass(frozen=True)
class ExecutionWindow:

    start: date
    end: date
    trigger_type: str

    @property
    def window_start(self):

        return datetime.combine(
            self.start,
            datetime.min.time(),
            tzinfo=timezone.utc,
        )

    @property
    def window_end(self):

        return datetime.combine(
            self.end,
            datetime.min.time(),
            tzinfo=timezone.utc,
        )


def validate_window(
    start,
    end,
    minimum,
    maximum,
    trigger_type="MANUAL",
):

    start_date = parse_date(start)
    end_date = parse_date(end)

    minimum_date = parse_date(minimum)
    maximum_date = parse_date(maximum)

    if minimum_date >= maximum_date:

        raise ValueError("Invalid configured date range.")

    if trigger_type not in {"MANUAL", "BACKFILL"}:

        raise ValueError("Unsupported historical trigger type.")

    if end_date - start_date != timedelta(days=1):

        raise ValueError(
            "Each execution requires exactly one day."
        )

    if (
        start_date < minimum_date
        or end_date > maximum_date
    ):

        raise ValueError(
            "Execution exceeds the configured historical range."
        )

    return ExecutionWindow(
        start=start_date,
        end=end_date,
        trigger_type=trigger_type,
    )


def resolve_historical_request(
    raw_conf,
    historical_config,
):

    conf = json.loads(raw_conf)

    if conf is None:

        conf = {}

    if not isinstance(conf, dict):

        raise ValueError(
            "Historical configuration must be an object."
        )

    allowed = {
        "window_start",
        "window_end",
        "trigger_type",
    }

    if set(conf) - allowed:

        raise ValueError(
            "Unexpected historical configuration fields."
        )

    has_start = "window_start" in conf
    has_end = "window_end" in conf

    if has_start != has_end:

        raise ValueError(
            "Both execution window boundaries are required."
        )

    trigger_type = conf.get(
        "trigger_type",
        "MANUAL",
    )

    if trigger_type == "BACKFILL" and not has_start:

        raise ValueError(
            "Backfill requires explicit execution dates."
        )

    return validate_window(
        start=conf.get("window_start", DEFAULT_START),
        end=conf.get("window_end", DEFAULT_END),
        minimum=historical_config["start_date_inclusive"],
        maximum=historical_config["end_date_exclusive"],
        trigger_type=trigger_type,
    )


def plan_backfill(start, end, historical_config):

    first = parse_date(start)
    last = parse_date(end)

    days = (last - first).days

    if not 1 <= days <= MAX_BACKFILL_DAYS:

        raise ValueError(
            "Backfill must contain between one and seven days."
        )

    windows = []

    for offset in range(days):

        current = first + timedelta(days=offset)

        following = current + timedelta(days=1)

        windows.append(
            validate_window(
                start=current.isoformat(),
                end=following.isoformat(),
                minimum=historical_config[
                    "start_date_inclusive"
                ],
                maximum=historical_config[
                    "end_date_exclusive"
                ],
                trigger_type="BACKFILL",
            )
        )

    return tuple(windows)
