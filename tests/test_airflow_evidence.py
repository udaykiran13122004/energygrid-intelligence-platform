"""Tests for conservative Airflow recovery evidence."""

import unittest

from src.operations.airflow_evidence import (
    is_terminal_failure,
)


class TestAirflowEvidence(unittest.TestCase):

    def evidence(
        self,
        state="failed",
        ended=True,
        task_states=("success", "failed", "upstream_failed"),
    ):

        return {
            "state": state,
            "ended": ended,
            "tasks": [
                {"state": task_state}
                for task_state in task_states
            ],
        }

    def test_confirmed_terminal_failure(self):

        self.assertTrue(
            is_terminal_failure(self.evidence())
        )

    def test_successful_run_rejected(self):

        self.assertFalse(
            is_terminal_failure(
                self.evidence(state="success")
            )
        )

    def test_running_run_rejected(self):

        self.assertFalse(
            is_terminal_failure(
                self.evidence(state="running")
            )
        )

    def test_unfinished_run_rejected(self):

        self.assertFalse(
            is_terminal_failure(
                self.evidence(ended=False)
            )
        )

    def test_active_tasks_rejected(self):

        for state in (
            "running",
            "queued",
            "scheduled",
            "deferred",
            "up_for_retry",
            None,
        ):

            with self.subTest(state=state):

                self.assertFalse(
                    is_terminal_failure(
                        self.evidence(
                            task_states=("failed", state)
                        )
                    )
                )

    def test_missing_tasks_rejected(self):

        self.assertFalse(
            is_terminal_failure(
                self.evidence(task_states=())
            )
        )

    def test_missing_failed_task_rejected(self):

        self.assertFalse(
            is_terminal_failure(
                self.evidence(
                    task_states=("success", "skipped")
                )
            )
        )


if __name__ == "__main__":

    unittest.main()
