"""AI investigation observability and audit intelligence."""

import pandas as pd
import plotly.express as px
import streamlit as st

from src.dashboard.components import (
    empty_state,
    metric_card,
    page_header,
)
from src.dashboard.queries import (
    get_investigation_details,
    get_investigation_inventory,
)
from src.dashboard.theme import (
    STATUS_COLORS,
    style_chart,
)


@st.cache_data(ttl=30, show_spinner=False)
def load_investigation_inventory():
    return get_investigation_inventory()


@st.cache_data(ttl=30, show_spinner=False)
def load_investigation_details(case_id):
    return get_investigation_details(case_id)


def render_ai_investigations():
    page_header(
        "06 / AI Observability",
        "AI Investigation Intelligence",
        "Agent execution, model usage, evidence and audit traceability.",
    )

    inventory = load_investigation_inventory()
    summary = inventory["summary"]

    metrics = (
        (
            "Investigation cases",
            summary["cases"],
            "Registered investigation workflows",
            "primary",
        ),
        (
            "Successful investigations",
            summary["succeeded"],
            "Successfully completed cases",
            "success",
        ),
        (
            "LLM model calls",
            summary["model_calls"],
            "Recorded model interactions",
            "ai",
        ),
        (
            "Evidence collected",
            summary["evidence"],
            "Recorded evidence items",
            "warning",
        ),
    )

    for column, metric in zip(st.columns(4), metrics, strict=True):
        with column:
            metric_card(*metric)

    st.divider()

    st.subheader("Investigation Governance")

    st.info(
        "Recovery recommendations require human approval. "
        "This dashboard cannot execute recovery actions."
    )

    columns = st.columns(3)

    columns[0].metric("Failed investigations", summary["failed"])
    columns[1].metric("Generated reports", summary["reports"])
    columns[2].metric("Access mode", "Read-only")

    if not inventory["cases"]:
        empty_state(
            "No investigation cases are recorded. "
            "AI performance cannot yet be evaluated."
        )
    else:
        render_cases(inventory["cases"])

    st.divider()
    st.subheader("LLM Model Observability")

    if not inventory["usage"]:
        empty_state("No model-call records are available.")
    else:
        usage = pd.DataFrame(inventory["usage"])

        figure = px.bar(
            usage,
            x="model_name",
            y="calls",
            color="status",
            color_discrete_map=STATUS_COLORS,
            barmode="stack",
            text_auto=True,
            title="Model Calls by Execution Status",
        )

        st.plotly_chart(
            style_chart(figure),
            width="stretch",
        )

        st.caption(
            "Up to 500 model/status groups. "
            "Missing token counts are not treated as zero."
        )

        st.dataframe(
            usage,
            hide_index=True,
            width="stretch",
        )


def render_cases(records):
    st.divider()
    st.subheader("Investigation Case Intelligence")

    st.caption(
        "Global totals are shown above. Case analysis uses the latest 500 cases."
    )

    frame = pd.DataFrame(records)

    statuses = st.multiselect(
        "Investigation status",
        sorted(frame["status"].unique()),
    )

    if statuses:
        frame = frame[frame["status"].isin(statuses)]

    if frame.empty:
        empty_state("No cases match the selected filters.")
        return

    distribution = frame.groupby("status").size().reset_index(name="cases")

    figure = px.pie(
        distribution,
        names="status",
        values="cases",
        color="status",
        color_discrete_map=STATUS_COLORS,
        hole=0.65,
        title="Investigation Lifecycle Status",
    )

    st.plotly_chart(
        style_chart(figure),
        width="stretch",
    )

    st.dataframe(
        frame,
        hide_index=True,
        width="stretch",
    )

    labels = {
        row["case_id"]: (
            f"{row['model_name']} | {row['status']} | {row['case_id'][:8]}"
        )
        for row in frame.to_dict("records")
    }

    selected = st.selectbox(
        "Inspect investigation",
        list(labels),
        format_func=labels.__getitem__,
    )

    case = frame.loc[frame["case_id"] == selected].iloc[0]

    st.subheader("Investigation Resource Budgets")

    for label, used_key, max_key in (
        ("Tool calls", "tool_calls_used", "max_tool_calls"),
        ("Model calls", "model_calls_used", "max_model_calls"),
    ):
        used = int(case[used_key])
        maximum = int(case[max_key])

        st.progress(
            used / maximum,
            text=f"{label}: {used} / {maximum}",
        )

    details = load_investigation_details(selected)

    st.subheader("Agent Execution Timeline")

    if details["steps"]:
        steps = pd.DataFrame(details["steps"])

        completed = steps.dropna(subset=["started_at", "finished_at"])

        if not completed.empty:
            figure = px.timeline(
                completed,
                x_start="started_at",
                x_end="finished_at",
                y="step_key",
                color="status",
                color_discrete_map=STATUS_COLORS,
                title="Completed Agent Execution Steps",
            )

            figure.update_yaxes(autorange="reversed")

            st.plotly_chart(
                style_chart(figure),
                width="stretch",
            )

        st.dataframe(
            steps,
            hide_index=True,
            width="stretch",
        )
    else:
        empty_state("No agent steps are recorded.")

    for key, title in (
        ("evidence", "Evidence Traceability"),
        ("events", "Investigation Audit History"),
        ("reports", "Report Integrity Metadata"),
    ):
        st.subheader(title)

        if details[key]:
            st.dataframe(
                pd.DataFrame(details[key]),
                hide_index=True,
                width="stretch",
            )
        else:
            empty_state("No records are available.")
