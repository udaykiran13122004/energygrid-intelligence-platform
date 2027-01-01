"""Data quality intelligence and validation analytics."""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.components import (
    empty_state,
    metric_card,
    page_header,
)
from src.dashboard.queries import get_quality_inventory
from src.dashboard.theme import (
    CRITICAL,
    STATUS_COLORS,
    SUCCESS,
    style_chart,
)

FRESHNESS_THRESHOLD_HOURS = 24


@st.cache_data(ttl=30, show_spinner=False)
def load_quality_inventory():
    return get_quality_inventory()


def render_data_quality():
    page_header(
        "04 / Data Reliability",
        "Data Quality Intelligence",
        "Validation performance, freshness and reliability diagnostics.",
    )

    records = load_quality_inventory()

    st.caption("Analysis of the latest 2,000 recorded validation attempts.")

    if not records:
        empty_state("No quality validation records are available.")
        return

    frame = pd.DataFrame(records)

    frame["checked_at"] = pd.to_datetime(frame["checked_at"], utc=True)

    columns = st.columns(3)

    with columns[0]:
        pipelines = st.multiselect(
            "Pipeline",
            sorted(frame["pipeline_key"].unique()),
        )

    with columns[1]:
        results = st.multiselect(
            "Validation result",
            sorted(frame["result"].unique()),
        )

    with columns[2]:
        severities = st.multiselect(
            "Configured severity",
            sorted(frame["severity"].unique()),
        )

    if pipelines:
        frame = frame[frame["pipeline_key"].isin(pipelines)]

    if results:
        frame = frame[frame["result"].isin(results)]

    if severities:
        frame = frame[frame["severity"].isin(severities)]

    if frame.empty:
        empty_state("No validations match the selected filters.")
        return

    frame = frame.copy()

    total = len(frame)
    passed = int(frame["result"].eq("PASSED").sum())
    failed = int(frame["result"].eq("FAILED").sum())

    pass_rate = passed / total * 100

    error_severity = int(frame["severity"].eq("ERROR").sum())

    metrics = (
        (
            "Quality pass rate",
            f"{pass_rate:.1f}%",
            "Passed / matching validations",
            "success" if passed == total else "warning",
        ),
        (
            "Total validations",
            total,
            "Matching validation attempts",
            "primary",
        ),
        (
            "Failed validations",
            failed,
            "Explicit FAILED results",
            "critical" if failed else "success",
        ),
        (
            "Error-severity checks",
            error_severity,
            "Configured severity, not failures",
            "ai",
        ),
    )

    for column, metric in zip(st.columns(4), metrics, strict=True):
        with column:
            metric_card(*metric)

    latest = frame["checked_at"].max()

    age_hours = (pd.Timestamp.now(tz="UTC") - latest).total_seconds() / 3600

    st.caption(f"Latest matching validation: {latest:%Y-%m-%d %H:%M:%S} UTC")

    if age_hours < 0:
        st.warning("Validation timestamp is ahead of the current clock.")
    elif age_hours >= FRESHNESS_THRESHOLD_HOURS:
        st.warning(
            f"Latest matching validation is {age_hours:.1f} hours old. "
            "Historical success does not establish current data quality."
        )
    else:
        st.info(f"Latest matching validation is {age_hours:.1f} hours old.")

    st.divider()

    left, right = st.columns(2)

    with left:
        figure = go.Figure(
            go.Indicator(
                mode="gauge+number",
                value=pass_rate,
                number={"suffix": "%", "valueformat": ".1f"},
                title={"text": "Validation Pass Rate"},
                gauge={
                    "axis": {"range": [0, 100]},
                    "bar": {"color": SUCCESS if passed == total else "#FBBF24"},
                    "steps": [{"range": [0, 100], "color": "#263448"}],
                },
            )
        )

        st.plotly_chart(
            style_chart(figure, show_legend=False),
            width="stretch",
        )

    with right:
        distribution = frame.groupby("result").size().reset_index(name="checks")

        figure = px.bar(
            distribution,
            x="result",
            y="checks",
            color="result",
            color_discrete_map=STATUS_COLORS,
            text_auto=True,
            title="Validation Result Distribution",
            labels={
                "result": "Result",
                "checks": "Validations",
            },
        )

        st.plotly_chart(
            style_chart(figure, show_legend=False),
            width="stretch",
        )

    st.subheader("Pipeline Quality Performance")

    pipeline_summary = (
        frame.groupby(["pipeline_key", "result"]).size().reset_index(name="checks")
    )

    figure = px.bar(
        pipeline_summary,
        x="checks",
        y="pipeline_key",
        color="result",
        color_discrete_map=STATUS_COLORS,
        orientation="h",
        barmode="stack",
        text_auto=True,
        title="Quality Validations by Pipeline",
        labels={
            "pipeline_key": "Pipeline",
            "checks": "Validations",
            "result": "Result",
        },
    )

    st.plotly_chart(
        style_chart(figure, height=420),
        width="stretch",
    )

    st.subheader("Validation History")

    frame["validation_date"] = frame["checked_at"].dt.floor("D")

    daily = (
        frame.groupby(["validation_date", "result"]).size().reset_index(name="checks")
    )

    figure = px.bar(
        daily,
        x="validation_date",
        y="checks",
        color="result",
        color_discrete_map=STATUS_COLORS,
        barmode="stack",
        title="Recorded Daily Validation Activity",
        labels={
            "validation_date": "Date (UTC)",
            "checks": "Validations",
        },
    )

    st.plotly_chart(
        style_chart(figure),
        width="stretch",
    )

    st.caption(
        "Only dates with recorded validations are displayed. "
        "Missing dates do not imply successful validation."
    )

    st.subheader("Validation Check Coverage")

    check_summary = (
        frame.groupby(["check_key", "result"]).size().reset_index(name="checks")
    )

    figure = px.bar(
        check_summary,
        x="checks",
        y="check_key",
        color="result",
        color_discrete_map=STATUS_COLORS,
        orientation="h",
        barmode="stack",
        text_auto=True,
        title="Validation Attempts by Check",
        labels={
            "check_key": "Quality check",
            "checks": "Attempts",
        },
    )

    st.plotly_chart(
        style_chart(figure, height=500),
        width="stretch",
    )

    st.subheader("Quality Check Explorer")

    st.dataframe(
        frame[
            [
                "pipeline_key",
                "check_key",
                "result",
                "severity",
                "attempt_number",
                "checked_at",
                "expected_type",
                "observed_type",
                "run_id",
            ]
        ],
        hide_index=True,
        width="stretch",
        column_config={
            "pipeline_key": "Pipeline",
            "check_key": "Validation check",
            "result": "Result",
            "severity": "Configured severity",
            "checked_at": "Checked at (UTC)",
            "expected_type": "Expected value type",
            "observed_type": "Observed value type",
        },
    )

    st.subheader("Failure Diagnostics")

    failures = frame[frame["result"].eq("FAILED")]

    if failures.empty:
        st.info("No explicit FAILED results in the selected records.")
    else:
        st.markdown(f":red[{len(failures)} failed validation attempts]")

        figure = px.bar(
            failures.groupby("check_key").size().reset_index(name="failures"),
            x="failures",
            y="check_key",
            orientation="h",
            color_discrete_sequence=[CRITICAL],
            title="Failed Validation Checks",
        )

        st.plotly_chart(
            style_chart(figure, show_legend=False),
            width="stretch",
        )

        st.dataframe(
            failures[
                [
                    "pipeline_key",
                    "check_key",
                    "severity",
                    "checked_at",
                    "run_id",
                ]
            ],
            hide_index=True,
            width="stretch",
        )
