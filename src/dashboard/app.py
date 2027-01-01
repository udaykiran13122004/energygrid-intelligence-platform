"""EnergyGrid operational intelligence dashboard."""

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st
from snowflake.connector.errors import Error as SnowflakeError

from src.dashboard.advanced_energy_page import load_advanced_energy
from src.dashboard.components import (
    empty_state,
    metric_card,
    page_header,
)
from src.dashboard.db import dashboard_database_name
from src.dashboard.energy_page import (
    load_daily_demand,
    load_energy_authorities,
    load_energy_inventory,
    render_energy_analytics,
)
from src.dashboard.incident_page import (
    load_incident_events,
    load_monitoring_inventory,
    render_incident_monitoring,
)
from src.dashboard.investigation_page import (
    load_investigation_details,
    load_investigation_inventory,
    render_ai_investigations,
)
from src.dashboard.pipeline_page import (
    load_pipeline_inventory,
    load_pipeline_tasks,
    render_pipeline_operations,
)
from src.dashboard.quality_page import (
    load_quality_inventory,
    render_data_quality,
)
from src.dashboard.queries import (
    get_database_health,
    get_operational_summary,
    get_overview,
)
from src.dashboard.theme import (
    CHART_COLORS,
    STATUS_COLORS,
    style_chart,
)

st.set_page_config(
    page_title="EnergyGrid Intelligence",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(ttl=30, show_spinner=False)
def load_overview():
    return get_overview()


@st.cache_data(ttl=30, show_spinner=False)
def load_health():
    return get_database_health()


@st.cache_data(ttl=30, show_spinner=False)
def load_operational_summary():
    return get_operational_summary()


def render_overview():
    page_header(
        "01 / Executive Intelligence",
        "Operational Overview",
        "Pipeline execution, quality validation and incident intelligence.",
    )

    overview = load_overview()
    summary = load_operational_summary()

    metrics = (
        (
            "Pipeline executions",
            "pipeline_runs",
            "Registered pipeline runs",
            "primary",
        ),
        (
            "Quality validations",
            "quality_checks",
            "Recorded quality checks",
            "success",
        ),
        (
            "Monitoring incidents",
            "incidents",
            "Recorded incidents",
            "warning",
        ),
        (
            "AI investigations",
            "investigation_cases",
            "Investigation cases",
            "ai",
        ),
    )

    for column, metric in zip(st.columns(4), metrics, strict=True):
        label, key, description, accent = metric

        with column:
            metric_card(
                label,
                overview[key],
                description,
                accent,
            )

    st.write("")
    st.subheader("Operational Intelligence")

    left, right = st.columns(2)

    with left:
        if summary["pipeline_status"]:
            frame = pd.DataFrame(summary["pipeline_status"])

            figure = px.pie(
                frame,
                names="status",
                color="status",
                color_discrete_map=STATUS_COLORS,
                values="records",
                hole=0.65,
                title="Pipeline Execution Status",
                color_discrete_sequence=list(CHART_COLORS),
            )

            figure.update_traces(textinfo="label+percent")

            st.plotly_chart(
                style_chart(figure),
                width="stretch",
            )
        else:
            empty_state("No pipeline executions recorded.")

    with right:
        if summary["quality_results"]:
            frame = pd.DataFrame(summary["quality_results"])

            figure = px.bar(
                frame,
                x="result",
                y="records",
                color="result",
                color_discrete_map=STATUS_COLORS,
                text_auto=True,
                title="Data Quality Results",
                color_discrete_sequence=list(CHART_COLORS),
                labels={
                    "result": "Validation result",
                    "records": "Checks",
                },
            )

            st.plotly_chart(
                style_chart(
                    figure,
                    show_legend=False,
                ),
                width="stretch",
            )
        else:
            empty_state("No quality validations recorded.")

    st.divider()
    st.subheader("Recent Pipeline Executions")
    st.caption("Latest 10 registered pipeline runs")

    if summary["recent_runs"]:
        frame = pd.DataFrame(summary["recent_runs"])

        frame["duration_seconds"] = pd.to_numeric(frame["duration_seconds"])

        st.dataframe(
            frame,
            hide_index=True,
            width="stretch",
            column_config={
                "pipeline_key": "Pipeline",
                "status": "Status",
                "started_at": "Started (UTC)",
                "finished_at": "Finished (UTC)",
                "duration_seconds": st.column_config.NumberColumn(
                    "Duration (seconds)",
                    format="%.2f",
                ),
            },
        )
    else:
        empty_state("No recent pipeline executions.")

    st.divider()

    if overview["incidents"] == 0:
        empty_state("No monitoring incidents are currently recorded.")

    if overview["investigation_cases"] == 0:
        empty_state("No AI investigation cases are currently recorded.")


def render_health():
    st.header("Platform Health")

    health = load_health()

    st.success("PostgreSQL connection verified")

    columns = st.columns(3)

    columns[0].metric(
        "PostgreSQL",
        health["server_version"],
    )

    columns[1].metric(
        "Access mode",
        "Read-only",
    )

    columns[2].metric(
        "Timezone",
        health["timezone"],
    )

    st.divider()

    st.write("Database:", health["database_name"])
    st.write("Account:", health["username"])
    st.write("Last checked:", health["checked_at"])


def main():
    st.sidebar.title("⚡ EnergyGrid")
    st.sidebar.caption("Enterprise Intelligence Platform")

    page = st.sidebar.radio(
        "Navigation",
        [
            "Executive Overview",
            "Pipeline Operations",
            "Data Quality Intelligence",
            "Incident Monitoring",
            "AI Investigation Intelligence",
            "Platform Health",
            "Energy Analytics Intelligence",
        ],
    )

    st.sidebar.divider()

    if st.sidebar.button("Refresh data"):
        load_overview.clear()
        load_health.clear()
        load_operational_summary.clear()
        load_pipeline_inventory.clear()
        load_pipeline_tasks.clear()
        load_quality_inventory.clear()
        load_monitoring_inventory.clear()
        load_incident_events.clear()
        load_investigation_inventory.clear()
        load_investigation_details.clear()
        load_energy_inventory.clear()
        load_energy_authorities.clear()
        load_daily_demand.clear()
        load_advanced_energy.clear()
        st.rerun()

    st.sidebar.caption("Operations cache: 30 seconds")
    st.sidebar.caption("Energy cache: 5 minutes")

    st.sidebar.caption("Local development | Read-only access")

    st.title("⚡ EnergyGrid Intelligence Platform")

    try:
        database_name = dashboard_database_name()

        st.sidebar.caption(f"PostgreSQL: {database_name}")

        if database_name == "energygrid_ops_test":
            st.sidebar.warning("DEMONSTRATION MODE")

            st.warning(
                "Demonstration environment: PostgreSQL test records "
                "include historical fixtures and live investigation results. "
                "These are not production operational totals. "
                "Snowflake analytical datasets are shared."
            )
        else:
            st.sidebar.success("OPERATIONAL MODE")

        if page == "Executive Overview":
            render_overview()
        elif page == "Pipeline Operations":
            render_pipeline_operations()
        elif page == "Data Quality Intelligence":
            render_data_quality()
        elif page == "Incident Monitoring":
            render_incident_monitoring()
        elif page == "AI Investigation Intelligence":
            render_ai_investigations()
        elif page == "Energy Analytics Intelligence":
            render_energy_analytics()
        else:
            render_health()

    except (psycopg.Error, SnowflakeError, RuntimeError, OSError):
        st.error(
            "Dashboard data is unavailable. "
            "Verify database connectivity and dashboard credentials."
        )


if __name__ == "__main__":
    main()
