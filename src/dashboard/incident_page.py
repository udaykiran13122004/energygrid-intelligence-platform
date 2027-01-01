"""Monitoring coverage and incident lifecycle intelligence."""

import pandas as pd
import plotly.express as px
import streamlit as st

from src.dashboard.components import (
    empty_state,
    metric_card,
    page_header,
)
from src.dashboard.queries import (
    get_incident_events,
    get_monitoring_inventory,
)
from src.dashboard.theme import (
    CRITICAL,
    PRIMARY,
    STATUS_COLORS,
    SUCCESS,
    WARNING,
    style_chart,
)

SEVERITY_COLORS = {
    "WARNING": WARNING,
    "ERROR": "#FB923C",
    "CRITICAL": CRITICAL,
}

INCIDENT_COLORS = {
    "OPEN": CRITICAL,
    "ACKNOWLEDGED": WARNING,
    "RESOLVED": SUCCESS,
}


@st.cache_data(ttl=30, show_spinner=False)
def load_monitoring_inventory():
    return get_monitoring_inventory()


@st.cache_data(ttl=30, show_spinner=False)
def load_incident_events(incident_id):
    return get_incident_events(incident_id)


def render_incident_monitoring():
    page_header(
        "05 / Monitoring & Observability",
        "Incident Monitoring",
        "Monitoring coverage, incident lifecycle and alert intelligence.",
    )

    inventory = load_monitoring_inventory()
    summary = inventory["summary"]

    metrics = (
        (
            "Active incidents",
            summary["active_incidents"],
            "Open or acknowledged",
            "warning",
        ),
        (
            "Critical active incidents",
            summary["critical_incidents"],
            "Unresolved critical incidents",
            "critical",
        ),
        (
            "Resolved incidents",
            summary["resolved_incidents"],
            "Completed incident lifecycles",
            "success",
        ),
        (
            "Enabled monitoring rules",
            summary["enabled_rules"],
            "Enabled rule versions",
            "primary",
        ),
    )

    for column, metric in zip(st.columns(4), metrics, strict=True):
        with column:
            metric_card(*metric)

    if not summary["enabled_rules"]:
        st.warning(
            "No enabled monitoring rules are recorded. "
            "Monitoring coverage cannot be established."
        )

    if not summary["evaluations"]:
        st.warning(
            "No rule evaluations are recorded. "
            "Zero incidents does not establish platform health."
        )
    else:
        st.caption(f"Latest evaluation: {summary['latest_evaluation']} UTC")

    columns = st.columns(3)

    columns[0].metric("Rule evaluations", summary["evaluations"])

    columns[1].metric("Metric samples", summary["metric_samples"])

    columns[2].metric("Generated alerts", summary["alerts"])

    st.divider()
    st.subheader("Incident Intelligence")

    st.caption(
        "Global KPI totals are shown above. "
        "Incident charts use the latest 500 incident records."
    )

    render_incidents(inventory["incidents"])

    st.divider()
    st.subheader("Monitoring Rule Coverage")

    if not inventory["rules"]:
        empty_state("No monitoring rules are registered.")
    else:
        rules = pd.DataFrame(inventory["rules"])

        coverage = (
            rules.groupby(["category", "is_enabled"]).size().reset_index(name="rules")
        )

        coverage["state"] = coverage["is_enabled"].map(
            {True: "Enabled", False: "Disabled"}
        )

        figure = px.bar(
            coverage,
            x="rules",
            y="category",
            color="state",
            orientation="h",
            barmode="stack",
            color_discrete_map={
                "Enabled": SUCCESS,
                "Disabled": "#94A3B8",
            },
            title="Rule Coverage by Category",
            text_auto=True,
        )

        st.plotly_chart(
            style_chart(figure),
            width="stretch",
        )

        st.caption("Up to 500 registered rule versions.")

        st.dataframe(
            rules,
            hide_index=True,
            width="stretch",
        )

    st.divider()
    st.subheader("Rule Evaluation Intelligence")

    if not inventory["evaluations"]:
        empty_state("No monitoring evaluations are available.")
    else:
        evaluations = pd.DataFrame(inventory["evaluations"])

        distribution = (
            evaluations.groupby(["source_system", "result"])
            .size()
            .reset_index(name="evaluations")
        )

        figure = px.bar(
            distribution,
            x="source_system",
            y="evaluations",
            color="result",
            color_discrete_map=STATUS_COLORS,
            barmode="stack",
            title="Evaluation Results by Source",
            text_auto=True,
        )

        st.plotly_chart(
            style_chart(figure),
            width="stretch",
        )

        st.caption("Latest 2,000 monitoring evaluations.")

        st.dataframe(
            evaluations,
            hide_index=True,
            width="stretch",
        )

    st.divider()
    st.subheader("Alert History")

    if not inventory["alerts"]:
        empty_state("No monitoring alerts have been recorded.")
    else:
        st.caption("Latest 500 generated alerts.")

        st.dataframe(
            pd.DataFrame(inventory["alerts"]),
            hide_index=True,
            width="stretch",
        )


def render_incidents(records):
    if not records:
        empty_state("No incident records are available.")
        return

    frame = pd.DataFrame(records)

    left, right = st.columns(2)

    with left:
        statuses = st.multiselect(
            "Incident status",
            sorted(frame["status"].unique()),
        )

    with right:
        severities = st.multiselect(
            "Incident severity",
            sorted(frame["severity"].unique()),
        )

    if statuses:
        frame = frame[frame["status"].isin(statuses)]

    if severities:
        frame = frame[frame["severity"].isin(severities)]

    if frame.empty:
        empty_state("No incidents match the selected filters.")
        return

    left, right = st.columns(2)

    with left:
        distribution = frame.groupby("severity").size().reset_index(name="incidents")

        figure = px.bar(
            distribution,
            x="severity",
            y="incidents",
            color="severity",
            color_discrete_map=SEVERITY_COLORS,
            title="Incident Severity",
            text_auto=True,
        )

        st.plotly_chart(
            style_chart(figure, show_legend=False),
            width="stretch",
        )

    with right:
        distribution = frame.groupby("status").size().reset_index(name="incidents")

        figure = px.pie(
            distribution,
            names="status",
            values="incidents",
            color="status",
            color_discrete_map=INCIDENT_COLORS,
            hole=0.65,
            title="Incident Lifecycle Status",
        )

        st.plotly_chart(
            style_chart(figure),
            width="stretch",
        )

    st.subheader("Incident Duration")

    durations = frame.copy()

    durations["lifecycle_hours"] = pd.to_numeric(durations["lifecycle_hours"])

    durations["incident"] = (
        durations["rule_key"] + " / " + durations["incident_id"].str[:8]
    )

    figure = px.bar(
        durations,
        x="lifecycle_hours",
        y="incident",
        color="status",
        color_discrete_map=INCIDENT_COLORS,
        orientation="h",
        title="Incident Age or Resolution Duration (Hours)",
    )

    st.plotly_chart(
        style_chart(figure, height=420),
        width="stretch",
    )

    st.subheader("Incident Explorer")

    st.dataframe(
        frame,
        hide_index=True,
        width="stretch",
    )

    labels = {
        row["incident_id"]: (
            f"{row['rule_key']} | {row['severity']} | {row['incident_id'][:8]}"
        )
        for row in frame.to_dict("records")
    }

    selected = st.selectbox(
        "Inspect incident",
        list(labels),
        format_func=labels.__getitem__,
    )

    events = load_incident_events(selected)

    st.subheader("Incident Lifecycle Timeline")

    if not events:
        empty_state("No lifecycle events are recorded.")
        return

    event_frame = pd.DataFrame(events)

    figure = px.scatter(
        event_frame,
        x="occurred_at",
        y="event_type",
        color_discrete_sequence=[PRIMARY],
        title="Incident Event History",
    )

    figure.update_traces(marker={"size": 14})

    st.plotly_chart(
        style_chart(figure),
        width="stretch",
    )

    st.caption("Up to 500 lifecycle events.")

    st.dataframe(
        event_frame,
        hide_index=True,
        width="stretch",
    )
