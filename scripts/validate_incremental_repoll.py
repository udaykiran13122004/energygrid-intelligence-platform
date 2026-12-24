import json

from src.settings import load_config

from src.streaming.incremental_raw import (
    persist_incremental_poll
)

from src.streaming.incremental_publish import (
    load_poll_events,
    execute_poll
)

from src.streaming.publication_ledger import (
    connect_ledger
)

from src.streaming.historical_baseline import (
    iter_baseline_events
)


def main():

    config = load_config()

    connection = connect_ledger(config)

    try:

        previous_ids = {
            row[0]
            for row in connection.execute("""
                SELECT event_id
                FROM publication_ledger
                WHERE state = 'ACKNOWLEDGED'
            """)
        }

        assert connection.execute("""
            SELECT COUNT(*) FROM publication_ledger
            WHERE state = 'PENDING'
        """).fetchone()[0] == 0

    finally:

        connection.close()

    print("Previously acknowledged events:", len(previous_ids))

    report = persist_incremental_poll()

    poll_id = report["run_id"]

    events = load_poll_events(poll_id, config)

    current_ids = {
        event["event_id"]
        for event in events
    }

    expected_skipped = len(
        current_ids & previous_ids
    )

    expected_new = len(
        current_ids - previous_ids
    )

    print("Fresh poll ID:", poll_id)
    print("Fresh poll events:", len(events))
    print("Expected duplicates:", expected_skipped)
    print("Expected new event versions:", expected_new)

    result = execute_poll(poll_id)

    assert result["skipped_events"] == expected_skipped

    assert result["acknowledged_records"] == expected_new

    assert result["input_events"] == len(events)

    assert (
        result["new_observations"]
        + result["revised_observations"]
        == expected_new
    )

    if expected_new == 0:

        assert (
            result["initial_offsets"]
            == result["final_offsets"]
        )

    connection = connect_ledger(config)

    try:

        final_ids = {
            row[0]
            for row in connection.execute("""
                SELECT event_id
                FROM publication_ledger
                WHERE state = 'ACKNOWLEDGED'
            """)
        }

        assert final_ids == previous_ids | current_ids

        assert connection.execute("""
            SELECT COUNT(*) FROM publication_ledger
            WHERE state = 'PENDING'
        """).fetchone()[0] == 0

        assert connection.execute(
            "PRAGMA integrity_check"
        ).fetchone()[0] == "ok"

    finally:

        connection.close()

    historical_ids = {
        event["event_id"]
        for event in iter_baseline_events(config)
    }

    assert len(historical_ids) == 18886

    assert historical_ids <= final_ids

    print("=" * 60)

    print(json.dumps({
        "poll_id": poll_id,
        "previous_events": len(previous_ids),
        "fresh_poll_events": len(current_ids),
        "duplicates_skipped": expected_skipped,
        "new_event_versions": expected_new,
        "final_acknowledged_events": len(final_ids),
        "historical_events_preserved": len(historical_ids),
        "pending_publications": 0
    }, indent=4))

    print("=" * 60)

    print("INDEPENDENT API REPOLL VALIDATION: PASSED")


if __name__ == "__main__":

    main()
