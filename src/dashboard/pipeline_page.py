"""Pipeline execution and task-level intelligence."""

import pandas as pd
import plotly.express as px
import streamlit as st

from src.dashboard.components import (
    empty_state,
    metric_card,
    page_header,
)
from src.dashboard.queries import (
    get_pipeline_inventory,
    get_pipeline_tasks,
)
from src.dashboard.theme import STATUS_COLORS, style_chart

STALE_THRESHOLD_SECONDS = 24 * 60 * 60


@st.cache_data(ttl=30, show_spinner=False)
def load_pipeline_inventory():
    return get_pipeline_inventory()


@st.cache_data(ttl=30, show_spinner=False)
def load_pipeline_tasks(run_id):
    return get_pipeline_tasks(run_id)


def render_pipeline_operations():
    page_header(
        "03 / Pipeline Intelligence",
        "Pipeline Operations",
        "Execution monitoring, performance and task-level diagnostics.",
    )

    inventory = load_pipeline_inventory()

    st.caption(
        "Latest 500 registered executions. Potentially stale threshold: 24 hours."
    )

    if not inventory["runs"]:
        empty_state("No pipeline executions are available.")
        return

    frame = pd.DataFrame(inventory["runs"])

    frame["duration_seconds"] = pd.to_numeric(frame["duration_seconds"])

    frame["running_age_seconds"] = pd.to_numeric(frame["running_age_seconds"])

    left, right = st.columns(2)

    with left:
        pipelines = st.multiselect(
            "Pipeline filter",
            sorted(frame["pipeline_key"].unique()),
        )

    with right:
        statuses = st.multiselect(
            "Execution status",
            sorted(frame["status"].unique()),
        )

    if pipelines:
        frame = frame[frame["pipeline_key"].isin(pipelines)]

    if statuses:
        frame = frame[frame["status"].isin(statuses)]

    if frame.empty:
        empty_state("No executions match the selected filters.")
        return

    frame = frame.copy()

    stale = frame["status"].eq("RUNNING") & frame["running_age_seconds"].ge(
        STALE_THRESHOLD_SECONDS
    )

    succeeded = int(frame["status"].eq("SUCCEEDED").sum())

    completed = frame[
        frame["finished_at"].notna() & frame["duration_seconds"].ge(0)
    ].copy()

    average = completed["duration_seconds"].mean()

    average_label = f"{average:.2f} s" if pd.notna(average) else "N/A"

    metrics = (
        ("Executions", len(frame), "Matching runs", "primary"),
        ("Succeeded", succeeded, "Successful runs", "success"),
        ("Potentially stale", int(stale.sum()), "Running > 24h", "warning"),
        ("Avg. duration", average_label, "Completed runs", "ai"),
    )

    for column, metric in zip(st.columns(4), metrics, strict=True):
        with column:
            metric_card(*metric)

    if stale.any():
        st.warning(
            "One or more executions have remained in RUNNING "
            "status for at least 24 hours. Review their lifecycle."
        )

        st.dataframe(
            frame.loc[
                stale,
                ["pipeline_key", "started_at", "running_age_seconds"],
            ]
            .assign(running_age_hours=lambda data: data["running_age_seconds"] / 3600)
            .drop(columns=["running_age_seconds"]),
            hide_index=True,
            width="stretch",
        )

    st.divider()

    distribution = frame.groupby("status").size().reset_index(name="executions")

    left, right = st.columns(2)

    with left:
        figure = px.bar(
            distribution,
            x="status",
            y="executions",
            color="status",
            color_discrete_map=STATUS_COLORS,
            text_auto=True,
            title="Execution Status",
        )

        st.plotly_chart(
            style_chart(figure, show_legend=False),
            width="stretch",
        )

    with right:
        if completed.empty:
            empty_state("No completed execution durations.")
        else:
            figure = px.bar(
                completed,
                x="duration_seconds",
                y="pipeline_key",
                color="status",
                color_discrete_map=STATUS_COLORS,
                barmode="group",
                orientation="h",
                hover_data=["run_id", "trigger_type"],
                title="Execution Duration (Seconds)",
            )

            st.plotly_chart(
                style_chart(figure),
                width="stretch",
            )

    st.subheader("Execution Timeline")

    if completed.empty:
        empty_state("No completed executions for the timeline.")
    else:
        completed["execution"] = (
            completed["pipeline_key"] + " / " + completed["run_id"].str[:8]
        )

        figure = px.timeline(
            completed,
            x_start="started_at",
            x_end="finished_at",
            y="execution",
            color="status",
            color_discrete_map=STATUS_COLORS,
            hover_data=["duration_seconds"],
            title="Completed Pipeline Executions",
        )

        figure.update_yaxes(autorange="reversed")

        st.plotly_chart(
            style_chart(figure, height=420),
            width="stretch",
        )

    st.subheader("Execution Explorer")

    st.dataframe(
        frame[
            [
                "run_id",
                "pipeline_key",
                "status",
                "trigger_type",
                "started_at",
                "finished_at",
                "duration_seconds",
            ]
        ],
        hide_index=True,
        width="stretch",
    )

    labels = {
        row["run_id"]: (
            f"{row['pipeline_key']} | {row['status']} | {row['run_id'][:8]}"
        )
        for row in frame.to_dict("records")
    }

    selected_run = st.selectbox(
        "Inspect execution",
        list(labels),
        format_func=labels.__getitem__,
    )

    tasks = load_pipeline_tasks(selected_run)

    st.subheader("Task-Level Intelligence")
    st.caption("Up to 200 task attempts for the selected execution.")

    if not tasks:
        empty_state("No task attempts recorded for this execution.")
        return

    task_frame = pd.DataFrame(tasks)

    columns = st.columns(3)

    columns[0].metric("Task attempts", len(task_frame))

    columns[1].metric(
        "Succeeded",
        int(task_frame["status"].eq("SUCCEEDED").sum()),
    )

    records = pd.to_numeric(task_frame["records_written"]).sum(min_count=1)

    columns[2].metric(
        "Recorded writes",
        f"{int(records):,}" if pd.notna(records) else "N/A",
    )

    if task_frame["records_written"].isna().any():
        st.caption(
            "Some throughput measurements are missing. "
            "Recorded writes may represent a partial total."
        )

    st.dataframe(
        task_frame,
        hide_index=True,
        width="stretch",
    )

    finished_tasks = task_frame.dropna(subset=["started_at", "finished_at"])

    if not finished_tasks.empty:
        figure = px.timeline(
            finished_tasks,
            x_start="started_at",
            x_end="finished_at",
            y="task_key",
            color="status",
            color_discrete_map=STATUS_COLORS,
            hover_data=["attempt_number"],
            title="Task Execution Timeline",
        )

        figure.update_yaxes(autorange="reversed")

        st.plotly_chart(
            style_chart(figure),
            width="stretch",
        )
