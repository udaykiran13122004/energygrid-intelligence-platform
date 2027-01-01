"""Regression tests for the Airflow DAG validation contract."""

import unittest
from datetime import timedelta
from types import SimpleNamespace

from scripts.check_airflow_dags import (
    EXPECTED_TASKS,
    validate_inventory,
)


class BashOperator(SimpleNamespace):
    pass


class EmptyOperator(SimpleNamespace):
    pass


def build_inventory():
    dags = {}

    for dag_id, expected in EXPECTED_TASKS.items():
        tasks = []

        for index, task_id in enumerate(expected):
            operator = (
                EmptyOperator
                if dag_id == "energygrid_operational_smoke_test"
                and task_id == "validation_complete"
                else BashOperator
            )

            tasks.append(
                operator(
                    task_id=task_id,
                    upstream_task_ids=(set() if index == 0 else {expected[index - 1]}),
                    downstream_task_ids=(
                        set() if index == len(expected) - 1 else {expected[index + 1]}
                    ),
                    retries=0,
                    execution_timeout=timedelta(minutes=5),
                )
            )

        dags[dag_id] = SimpleNamespace(
            tasks=tasks,
            catchup=False,
            max_active_runs=1,
            max_active_tasks=1,
        )

    return dags


class TestAirflowDagValidation(unittest.TestCase):
    def setUp(self):
        self.dags = build_inventory()
        self.dag_id = "energygrid_audited_smoke_test"
        self.dag = self.dags[self.dag_id]

    def validate(self):
        return validate_inventory(self.dags, {}, "3.4.1")

    def test_valid_inventory(self):
        report = self.validate()

        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["dag_count"], 6)
        self.assertEqual(report["task_count"], 22)
        self.assertEqual(report["dependency_edges"], 16)
        self.assertEqual(report["import_errors"], 0)

    def test_wrong_airflow_version(self):
        with self.assertRaisesRegex(ValueError, "Unexpected Airflow version"):
            validate_inventory(self.dags, {}, "2.10.0")

    def test_import_errors(self):
        with self.assertRaisesRegex(ValueError, "import errors detected"):
            validate_inventory(
                self.dags,
                {"broken.py": "ImportError"},
                "3.4.1",
            )

    def test_missing_dag(self):
        del self.dags[self.dag_id]

        with self.assertRaisesRegex(ValueError, "Unexpected DAG inventory"):
            self.validate()

    def test_unexpected_dag(self):
        self.dags["unexpected_dag"] = self.dag

        with self.assertRaisesRegex(ValueError, "Unexpected DAG inventory"):
            self.validate()

    def test_missing_task(self):
        self.dag.tasks.pop()

        with self.assertRaisesRegex(ValueError, "Unexpected task inventory"):
            self.validate()

    def test_duplicate_task(self):
        self.dag.tasks.append(self.dag.tasks[0])

        with self.assertRaisesRegex(ValueError, "Duplicate task IDs"):
            self.validate()

    def test_missing_upstream_dependency(self):
        self.dag.tasks[1].upstream_task_ids.clear()

        with self.assertRaisesRegex(ValueError, "Invalid upstream dependency"):
            self.validate()

    def test_missing_downstream_dependency(self):
        self.dag.tasks[0].downstream_task_ids.clear()

        with self.assertRaisesRegex(ValueError, "Invalid downstream dependency"):
            self.validate()

    def test_circular_dependency(self):
        first = self.dag.tasks[0]
        last = self.dag.tasks[-1]

        first.upstream_task_ids.add(last.task_id)
        last.downstream_task_ids.add(first.task_id)

        with self.assertRaisesRegex(ValueError, "Invalid upstream dependency"):
            self.validate()

    def test_catchup_enabled(self):
        self.dag.catchup = True

        with self.assertRaisesRegex(ValueError, "Catchup enabled"):
            self.validate()

    def test_unsafe_run_concurrency(self):
        self.dag.max_active_runs = 2

        with self.assertRaisesRegex(ValueError, "Invalid run concurrency"):
            self.validate()

    def test_unsafe_task_concurrency(self):
        self.dag.max_active_tasks = 2

        with self.assertRaisesRegex(ValueError, "Invalid task concurrency"):
            self.validate()

    def test_unexpected_retries(self):
        self.dag.tasks[0].retries = 3

        with self.assertRaisesRegex(ValueError, "Unexpected retry policy"):
            self.validate()

    def test_invalid_execution_timeouts(self):
        for timeout in (
            None,
            timedelta(seconds=0),
            timedelta(seconds=-1),
        ):
            with self.subTest(timeout=timeout):
                self.dag.tasks[0].execution_timeout = timeout

                with self.assertRaisesRegex(ValueError, "Invalid execution timeout"):
                    self.validate()

    def test_unexpected_operator(self):
        original = self.dag.tasks[0]

        self.dag.tasks[0] = EmptyOperator(**vars(original))

        with self.assertRaisesRegex(ValueError, "Unexpected operator"):
            self.validate()


if __name__ == "__main__":
    unittest.main()
