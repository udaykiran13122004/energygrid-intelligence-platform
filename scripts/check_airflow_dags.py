"""Validate EnergyGrid Airflow DAG imports and orchestration contracts."""

import argparse
import json
from graphlib import TopologicalSorter
from pathlib import Path

EXPECTED_TASKS = {
    "energygrid_audited_smoke_test": (
        "initialize_pipeline_run",
        "validate_project_runtime",
        "validate_operational_database",
        "finalize_pipeline_run",
    ),
    "energygrid_dbt_transformation": (
        "initialize_transformation_run",
        "validate_snowflake_transfer",
        "execute_dbt_build",
        "verify_dbt_artifacts",
        "finalize_transformation_run",
    ),
    "energygrid_historical_ingestion": (
        "initialize_historical_run",
        "extract_historical_data",
        "synchronize_raw_storage",
        "verify_remote_storage",
        "finalize_historical_run",
    ),
    "energygrid_monitoring_validation": (
        "collect_pipeline_health",
        "evaluate_quality_evidence",
        "synchronize_alerts",
        "summarize_monitoring",
    ),
    "energygrid_operational_smoke_test": (
        "validate_project_runtime",
        "validate_operational_database",
        "validation_complete",
    ),
    "energygrid_recovery_drill": ("simulate_interruption",),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_dag(dag_id, dag):
    expected = EXPECTED_TASKS[dag_id]

    tasks = {task.task_id: task for task in dag.tasks}

    require(
        len(tasks) == len(dag.tasks),
        f"Duplicate task IDs: {dag_id}",
    )

    require(
        set(tasks) == set(expected),
        f"Unexpected task inventory: {dag_id}",
    )

    graph = {task_id: sorted(task.upstream_task_ids) for task_id, task in tasks.items()}

    for index, task_id in enumerate(expected):
        parents = [] if index == 0 else [expected[index - 1]]

        children = [] if index == len(expected) - 1 else [expected[index + 1]]

        require(
            graph[task_id] == parents,
            f"Invalid upstream dependency: {dag_id}/{task_id}",
        )

        require(
            sorted(tasks[task_id].downstream_task_ids) == children,
            f"Invalid downstream dependency: {dag_id}/{task_id}",
        )

    order = tuple(TopologicalSorter(graph).static_order())

    require(
        order == expected,
        f"Unexpected task execution order: {dag_id}",
    )

    require(
        not dag.catchup,
        f"Catchup enabled: {dag_id}",
    )

    require(
        dag.max_active_runs == 1,
        f"Invalid run concurrency: {dag_id}",
    )

    require(
        dag.max_active_tasks == 1,
        f"Invalid task concurrency: {dag_id}",
    )

    operators = {}

    for task_id, task in tasks.items():
        label = f"{dag_id}/{task_id}"

        require(
            task.retries == 0,
            f"Unexpected retry policy: {label}",
        )

        require(
            task.execution_timeout is not None
            and task.execution_timeout.total_seconds() > 0,
            f"Invalid execution timeout: {label}",
        )

        operator = type(task).__name__

        expected_operator = (
            "EmptyOperator"
            if dag_id == "energygrid_operational_smoke_test"
            and task_id == "validation_complete"
            else "BashOperator"
        )

        require(
            operator == expected_operator,
            f"Unexpected operator: {label}",
        )

        operators[task_id] = operator

    return {
        "dag_id": dag_id,
        "task_count": len(tasks),
        "dependency_edges": sum(len(parents) for parents in graph.values()),
        "task_order": list(order),
        "upstream_dependencies": graph,
        "catchup": dag.catchup,
        "max_active_runs": dag.max_active_runs,
        "max_active_tasks": dag.max_active_tasks,
        "operators": operators,
    }


def validate_inventory(dags, import_errors, version):
    require(
        version == "3.4.1",
        "Unexpected Airflow version",
    )

    require(
        not import_errors,
        "Airflow DAG import errors detected",
    )

    require(
        set(dags) == set(EXPECTED_TASKS),
        "Unexpected DAG inventory",
    )

    inventory = [validate_dag(dag_id, dag) for dag_id, dag in sorted(dags.items())]

    return {
        "airflow_version": version,
        "dag_count": len(inventory),
        "task_count": sum(item["task_count"] for item in inventory),
        "dependency_edges": sum(item["dependency_edges"] for item in inventory),
        "import_errors": len(import_errors),
        "dags": inventory,
        "status": "passed",
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    parser.add_argument("dag_folder", type=Path)
    parser.add_argument("--report", required=True, type=Path)

    args = parser.parse_args()

    import airflow
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(
        dag_folder=str(args.dag_folder),
        safe_mode=False,
        load_op_links=False,
        collect_dags=True,
    )

    try:
        report = validate_inventory(
            bag.dags,
            bag.import_errors,
            airflow.__version__,
        )
    except ValueError as error:
        print(f"VALIDATION FAILED: {error}")
        return 1

    content = json.dumps(report, indent=2) + "\n"

    args.report.write_text(content, encoding="utf-8")

    print(content)
    print("PASS: Airflow DAG quality gate")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
