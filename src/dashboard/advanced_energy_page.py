"""Advanced energy intelligence visualizations."""

import pandas as pd
import plotly.express as px
import streamlit as st

from src.dashboard.advanced_energy_queries import get_advanced_energy
from src.dashboard.components import empty_state, metric_card
from src.dashboard.theme import (
    CHART_COLORS,
    CRITICAL,
    PRIMARY,
    SUCCESS,
    style_chart,
)


@st.cache_data(ttl=300, show_spinner=False)
def load_advanced_energy(transfer_run_id, authority_key, analytical_version):
    """Cache authority-level advanced analytical records."""

    return get_advanced_energy(
        transfer_run_id=transfer_run_id,
        authority_key=authority_key,
        analytical_version=analytical_version,
    )


def numeric_frame(records, columns):
    """Convert analytical numeric values without replacing missing data."""

    frame = pd.DataFrame(records)

    for column in columns:
        frame[column] = pd.to_numeric(
            frame[column],
            errors="coerce",
        )

    return frame


def display_chart(figure, height=400):
    """Render charts using the shared dashboard theme."""

    st.plotly_chart(
        style_chart(figure, height=height),
        width="stretch",
    )


def monthly_chart(records, columns, title, unit, kind="line"):
    """Render monthly metrics while preserving missing observations."""

    if not records:
        empty_state("No analytical observations available.")
        return

    frame = numeric_frame(records, columns)

    frame["GRID_MONTH_UTC"] = pd.to_datetime(frame["GRID_MONTH_UTC"])

    frame = frame.set_index("GRID_MONTH_UTC").sort_index()

    frame = frame.reindex(
        pd.date_range(
            frame.index.min(),
            frame.index.max(),
            freq="MS",
        )
    )

    frame.index.name = "Month"

    long_frame = frame.reset_index().melt(
        id_vars="Month",
        value_vars=list(columns),
        var_name="Metric",
        value_name="Value",
    )

    long_frame["Metric"] = long_frame["Metric"].str.replace("_", " ").str.title()

    chart = px.bar if kind == "bar" else px.line

    figure = chart(
        long_frame,
        x="Month",
        y="Value",
        color="Metric",
        title=title,
        labels={"Value": unit},
        color_discrete_sequence=list(CHART_COLORS),
    )

    if kind == "bar":
        figure.update_layout(barmode="group")
    else:
        figure.update_traces(connectgaps=False)

    display_chart(figure)


def render_generation(records):
    """Display positive generation and category composition."""

    st.subheader("Generation Mix Intelligence")

    if not records:
        empty_state("No generation records for this authority.")
        return

    frame = numeric_frame(
        records,
        (
            "NET_GENERATION_MWH",
            "POSITIVE_GENERATION_MWH",
            "NEGATIVE_GENERATION_MWH",
        ),
    )

    frame["Month"] = pd.to_datetime(frame["GRID_MONTH_UTC"])

    frame["Positive_GWh"] = frame["POSITIVE_GENERATION_MWH"] / 1000

    totals = frame.groupby(
        "GENERATION_CATEGORY",
        as_index=False,
    )["Positive_GWh"].sum(min_count=1)

    total = totals["Positive_GWh"].sum(min_count=1)

    renewable = totals.loc[
        totals["GENERATION_CATEGORY"].eq("RENEWABLE"),
        "Positive_GWh",
    ].sum(min_count=1)

    share = (
        renewable / total * 100
        if pd.notna(renewable) and pd.notna(total) and total > 0
        else None
    )

    left, middle, right = st.columns(3)

    with left:
        metric_card(
            "Positive generation",
            f"{total:,.2f} GWh" if pd.notna(total) else "N/A",
            "Across available monthly observations",
            "primary",
        )

    with middle:
        metric_card(
            "Renewable share",
            f"{share:.2f}%" if share is not None else "N/A",
            "Renewable category only; excludes hybrid",
            "success",
        )

    with right:
        metric_card(
            "Generation categories",
            frame["GENERATION_CATEGORY"].nunique(),
            "Categories represented in the dataset",
            "ai",
        )

    figure = px.bar(
        frame,
        x="Month",
        y="Positive_GWh",
        color="GENERATION_CATEGORY",
        title="Monthly Positive Electricity Generation",
        labels={
            "Positive_GWh": "Generation (GWh)",
            "GENERATION_CATEGORY": "Category",
        },
        color_discrete_sequence=list(CHART_COLORS),
    )

    display_chart(figure, height=450)

    positive = totals.loc[totals["Positive_GWh"].gt(0)]

    if not positive.empty:
        figure = px.pie(
            positive,
            names="GENERATION_CATEGORY",
            values="Positive_GWh",
            hole=0.65,
            title="Positive Generation Composition",
            color_discrete_sequence=list(CHART_COLORS),
        )

        figure.update_traces(textinfo="label+percent")

        display_chart(figure, height=440)

    st.caption(
        "Composition uses positive generation, not net generation. "
        "Negative generation is not included in the denominator."
    )


def render_forecast(records):
    """Display existing forecast accuracy metrics."""

    st.subheader("Forecast Accuracy Intelligence")

    monthly_chart(
        records,
        ("MAE_MW", "RMSE_MW"),
        "Monthly Absolute Forecast Errors",
        "Error (MW)",
    )

    monthly_chart(
        records,
        ("MAPE_PCT", "WAPE_PCT"),
        "Monthly Percentage Forecast Errors",
        "Error (%)",
    )

    monthly_chart(
        records,
        ("MEAN_FORECAST_BIAS_MW",),
        "Monthly Forecast Bias",
        "Bias (MW)",
    )

    st.caption(
        "Metrics are calculated by dbt for each monthly scope. "
        "Monthly percentages are not averaged into an overall KPI."
    )


def render_balance(records):
    """Display supply-demand balance and residual metrics."""

    st.subheader("Grid Reliability and Balance Intelligence")

    monthly_chart(
        records,
        (
            "EXACT_BALANCE_HOURS",
            "SUPPLY_ABOVE_DEMAND_HOURS",
            "SUPPLY_BELOW_DEMAND_HOURS",
        ),
        "Monthly Supply-Demand Balance",
        "Hours",
        kind="bar",
    )

    monthly_chart(
        records,
        (
            "OBSERVED_HOURS",
            "ELIGIBLE_BALANCE_HOURS",
        ),
        "Observed versus Eligible Balance Hours",
        "Hours",
    )

    monthly_chart(
        records,
        ("MEAN_ABSOLUTE_RESIDUAL_MW",),
        "Monthly Mean Absolute Balance Residual",
        "Residual (MW)",
    )

    monthly_chart(
        records,
        (
            "EXACT_BALANCE_RATE_PCT",
            "FLAGGED_BALANCE_RATE_PCT",
        ),
        "Monthly Grid Balance Rates",
        "Rate (%)",
    )

    st.caption(
        "These are analytical supply-demand balance indicators, "
        "not independently verified outage or reliability statistics."
    )


def render_weather(association, evaluation):
    """Display descriptive weather associations and model evaluation."""

    st.subheader("Weather Intelligence")

    if not association and not evaluation:
        empty_state("Weather intelligence is unavailable for this authority.")
        return

    for record in association:
        st.write(f"Weather station: {record['STATION']}")

        st.caption(
            f"Observation period: {record['PERIOD_START_UTC']} "
            f"to {record['PERIOD_END_UTC']} UTC (end exclusive)"
        )

        left, middle, right = st.columns(3)

        raw = record["RAW_CORRELATION"]
        adjusted = record["WITHIN_HOUR_CORRELATION"]

        with left:
            metric_card(
                "Raw correlation",
                f"{raw:.3f}" if raw is not None else "N/A",
                "Temperature-demand association",
                "primary",
            )

        with middle:
            metric_card(
                "Within-hour correlation",
                f"{adjusted:.3f}" if adjusted is not None else "N/A",
                "Association controlling for hour groups",
                "ai",
            )

        with right:
            metric_card(
                "Eligible observations",
                f"{record['ELIGIBLE_RECORDS']:,}",
                "Records eligible for association analysis",
                "success",
            )

        st.caption(str(record["ASSOCIATION_STATUS"]))

    for record in evaluation:
        st.write(f"Model evaluation: {record['STATION']}")

        improvement = record["MAE_IMPROVEMENT_PCT"]

        metric_card(
            "MAE improvement",
            f"{improvement:+.2f}%" if improvement is not None else "N/A",
            "Positive values indicate lower weather-model error",
            "success" if improvement is not None and improvement > 0 else "warning",
        )

        frame = pd.DataFrame(
            {
                "Model": ["Baseline", "Weather-enhanced"],
                "MAE": [
                    record["BASELINE_MAE_MW"],
                    record["WEATHER_MAE_MW"],
                ],
                "RMSE": [
                    record["BASELINE_RMSE_MW"],
                    record["WEATHER_RMSE_MW"],
                ],
            }
        )

        frame = frame.melt(
            id_vars="Model",
            var_name="Metric",
            value_name="Error",
        )

        frame["Error"] = pd.to_numeric(
            frame["Error"],
            errors="coerce",
        )

        figure = px.bar(
            frame,
            x="Metric",
            y="Error",
            color="Model",
            barmode="group",
            title="Baseline versus Weather-Enhanced Model",
            labels={"Error": "Error (MW)"},
            color_discrete_map={
                "Baseline": PRIMARY,
                "Weather-enhanced": (
                    SUCCESS if improvement is not None and improvement > 0 else CRITICAL
                ),
            },
        )

        display_chart(figure)

        st.caption(
            f"Evaluated records: {record['EVALUATED_RECORDS']} | "
            f"{record['EVALUATION_TYPE']}"
        )

        st.caption(
            f"Testing period: {record['TESTING_PERIOD_START_UTC']} "
            f"to {record['TESTING_PERIOD_END_UTC']} UTC"
        )

    st.warning(
        "Correlation does not establish causation. "
        "Model evaluation uses observed historical weather "
        "and does not establish live forecasting performance."
    )


def render_anomalies(records, events):
    """Display analytical anomaly hours and event trends."""

    st.subheader("Anomaly Intelligence")

    monthly_chart(
        records,
        ("ANOMALOUS_HOURS", "MULTI_SIGNAL_HOURS"),
        "Monthly Anomalous and Multi-Signal Hours",
        "Hours",
        kind="bar",
    )

    monthly_chart(
        records,
        ("P1_EXTREME_HOURS", "P2_SIGNIFICANT_HOURS"),
        "Monthly Anomaly Severity",
        "Hours",
        kind="bar",
    )

    monthly_chart(
        records,
        (
            "OBSERVED_ANOMALY_RATE_PCT",
            "EVALUATED_ANOMALY_RATE_PCT",
        ),
        "Monthly Analytical Anomaly Rates",
        "Rate (%)",
    )

    monthly_chart(
        events,
        (
            "ANOMALY_EVENTS",
            "EXTREME_EVENTS",
            "SIGNIFICANT_EVENTS",
        ),
        "Monthly Analytical Anomaly Events",
        "Events",
        kind="bar",
    )

    monthly_chart(
        events,
        ("AVG_EVENT_DURATION_HOURS", "LONGEST_EVENT_HOURS"),
        "Analytical Event Duration",
        "Hours",
    )

    st.caption(
        "Events are attributed to their starting month. "
        "Missing event months are not automatically treated as zero. "
        "Analytical anomaly events are not confirmed physical outages."
    )


def render_advanced_energy(scope, authority):
    """Render advanced analytical modules for the selected authority."""

    st.divider()

    st.header("Advanced Energy Intelligence")

    st.caption(
        f"Authority: {authority['BALANCING_AUTHORITY']} | "
        "Full available analytical history | "
        "Rule versions: 1.0.0 except selected analytical version"
    )

    st.info(
        "Advanced monthly analytics use their full available history. "
        "The daily demand date filters above do not restrict these charts. "
        "Weather intelligence has its own observation period."
    )

    with st.spinner("Loading advanced energy intelligence..."):
        results = load_advanced_energy(
            scope[0],
            authority["BALANCING_AUTHORITY_KEY"],
            scope[1],
        )

    selected = st.radio(
        "Advanced analytical module",
        options=(
            "Generation Mix",
            "Forecast Intelligence",
            "Grid Reliability",
            "Weather Intelligence",
            "Anomaly Intelligence",
        ),
        horizontal=True,
        key="advanced_energy_module",
    )

    if selected == "Generation Mix":
        render_generation(results["generation"])

    elif selected == "Forecast Intelligence":
        render_forecast(results["forecast"])

    elif selected == "Grid Reliability":
        render_balance(results["balance"])

    elif selected == "Weather Intelligence":
        render_weather(
            results["weather"],
            results["weather_model"],
        )

    else:
        render_anomalies(
            results["anomalies"],
            results["events"],
        )

    with st.expander("Advanced analytical data lineage"):
        st.write("Source: Snowflake / dbt analytical marts")
        st.write("Transfer run:", scope[0])
        st.write("Analytical rule version:", scope[1])
        st.write("Other analytical rule versions: 1.0.0")
        st.write("Scope: individual balancing authority")
        st.write("Monthly grain except weather evaluations")

        st.dataframe(
            pd.DataFrame(
                [
                    {"Dataset": name, "Records": len(rows)}
                    for name, rows in results.items()
                ]
            ),
            hide_index=True,
            width="stretch",
        )
