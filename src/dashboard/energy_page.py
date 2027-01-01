"""Historical energy demand intelligence dashboard."""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.advanced_energy_page import (
    render_advanced_energy,
)
from src.dashboard.components import (
    empty_state,
    metric_card,
    page_header,
)
from src.dashboard.energy_queries import (
    get_daily_demand,
    get_energy_authorities,
    get_energy_inventory,
    validate_date_range,
)
from src.dashboard.theme import (
    PRIMARY,
    SUCCESS,
    WARNING,
    style_chart,
)


@st.cache_data(ttl=300, show_spinner=False)
def load_energy_inventory():
    return get_energy_inventory()


@st.cache_data(ttl=300, show_spinner=False)
def load_energy_authorities(*scope):
    return get_energy_authorities(*scope)


@st.cache_data(ttl=300, show_spinner=False)
def load_daily_demand(*filters):
    return get_daily_demand(*filters)


def render_energy_analytics():
    page_header(
        "07 / Energy Intelligence",
        "Energy Demand Intelligence",
        "Historical electricity demand, grid coverage "
        "and analytical data quality across balancing authorities.",
    )

    with st.spinner("Discovering analytical datasets..."):
        inventory = load_energy_inventory()

    if not inventory:
        empty_state("No analytical datasets available.")
        return

    dataset_index = st.selectbox(
        "Analytical dataset",
        options=list(range(len(inventory))),
        format_func=lambda index: (
            f"{inventory[index]['START_DATE']} to "
            f"{inventory[index]['END_DATE']} | "
            f"{inventory[index]['AUTHORITIES']} authorities | "
            f"{inventory[index]['SOURCE_TRANSFER_RUN_ID'][:8]}"
        ),
    )

    dataset = inventory[dataset_index]

    scope = (
        dataset["SOURCE_TRANSFER_RUN_ID"],
        dataset["ANALYTICAL_RULE_VERSION"],
        dataset["DEMAND_MART_VERSION"],
    )

    authorities = load_energy_authorities(*scope)

    if not authorities:
        empty_state("No balancing authorities available.")
        return

    st.subheader("Analytical Filters")

    left, middle, right = st.columns(3)

    default_authority = next(
        (
            index
            for index, row in enumerate(authorities)
            if row["BALANCING_AUTHORITY"] == "CISO"
        ),
        0,
    )

    with left:
        authority_index = st.selectbox(
            "Balancing authority",
            options=list(range(len(authorities))),
            index=default_authority,
            format_func=lambda index: (
                f"{authorities[index]['BALANCING_AUTHORITY']} | "
                f"{authorities[index]['SOURCE_REGION']}"
            ),
        )

    authority = authorities[authority_index]

    with middle:
        start_date = st.date_input(
            "Start date",
            value=dataset["START_DATE"],
            min_value=dataset["START_DATE"],
            max_value=dataset["END_DATE"],
        )

    with right:
        end_date = st.date_input(
            "End date",
            value=dataset["END_DATE"],
            min_value=dataset["START_DATE"],
            max_value=dataset["END_DATE"],
        )

    try:
        validate_date_range(start_date, end_date)
    except ValueError as error:
        st.warning(str(error))
        return

    with st.spinner("Retrieving historical energy intelligence..."):
        records = load_daily_demand(
            *scope,
            authority["BALANCING_AUTHORITY_KEY"],
            start_date,
            end_date,
        )

    if not records:
        empty_state("No observations match the selected filters.")
        return

    frame = pd.DataFrame(records)

    frame["GRID_DATE_UTC"] = pd.to_datetime(frame["GRID_DATE_UTC"])

    frame = frame.sort_values("GRID_DATE_UTC")

    numeric_columns = (
        "MEAN_DEMAND_MW",
        "PEAK_DEMAND_MW",
        "COMPLETE_DAILY_DEMAND_MWH",
        "VALID_DEMAND_COVERAGE_PCT",
        "VALID_DEMAND_HOURS",
        "EXPECTED_HOURS",
    )

    for column in numeric_columns:
        frame[column] = pd.to_numeric(
            frame[column],
            errors="coerce",
        )

    if frame["GRID_DATE_UTC"].duplicated().any():
        raise RuntimeError("Duplicate analytical daily grain")

    complete_mask = frame["IS_COMPLETE_DEMAND_DAY"].eq(True)
    complete_days = int(complete_mask.sum())
    total_days = len(frame)
    incomplete_days = total_days - complete_days
    completeness = complete_days / total_days * 100

    expected_dates = (end_date - start_date).days + 1
    missing_dates = expected_dates - total_days

    st.divider()

    metrics = (
        (
            "Daily observations",
            f"{total_days:,}",
            "Recorded authority-day observations",
            "primary",
        ),
        (
            "Complete demand days",
            f"{complete_days:,}",
            "Days satisfying demand quality rules",
            "success",
        ),
        (
            "Incomplete demand days",
            f"{incomplete_days:,}",
            "Recorded days failing completeness rules",
            "warning",
        ),
        (
            "Day completeness",
            f"{completeness:.2f}%",
            "Complete days / recorded days",
            "ai",
        ),
    )

    for column, metric in zip(st.columns(4), metrics, strict=True):
        with column:
            metric_card(*metric)

    if missing_dates > 0:
        st.warning(
            f"{missing_dates:,} calendar dates have no "
            "daily observation in the selected range."
        )

    st.write("")
    st.subheader("Electricity Demand Performance")

    complete_frame = frame.loc[complete_mask]

    total_energy = complete_frame["COMPLETE_DAILY_DEMAND_MWH"].sum(min_count=1)

    peak_demand = frame["PEAK_DEMAND_MW"].max()

    expected_hours = frame["EXPECTED_HOURS"].sum()

    hour_coverage = (
        frame["VALID_DEMAND_HOURS"].sum() / expected_hours * 100
        if expected_hours > 0
        else None
    )

    performance = (
        (
            "Complete-day energy",
            f"{total_energy / 1000:,.2f} GWh" if pd.notna(total_energy) else "N/A",
            "Consumption across complete days only",
            "success",
        ),
        (
            "Observed peak demand",
            f"{peak_demand:,.2f} MW" if pd.notna(peak_demand) else "N/A",
            "Maximum recorded daily peak",
            "primary",
        ),
        (
            "Recorded-hour coverage",
            f"{hour_coverage:.2f}%" if hour_coverage is not None else "N/A",
            "Valid / expected hours on recorded days",
            "ai",
        ),
    )

    for column, metric in zip(st.columns(3), performance, strict=True):
        with column:
            metric_card(*metric)

    st.write("")

    chart_frame = frame.set_index("GRID_DATE_UTC").reindex(
        pd.date_range(start_date, end_date, freq="D")
    )

    chart_frame.index.name = "GRID_DATE_UTC"
    chart_frame = chart_frame.reset_index()

    demand = go.Figure()

    demand.add_trace(
        go.Scatter(
            x=chart_frame["GRID_DATE_UTC"],
            y=chart_frame["PEAK_DEMAND_MW"],
            name="Daily peak demand",
            mode="lines",
            line={"color": PRIMARY, "width": 2},
            connectgaps=False,
            hovertemplate="%{y:,.2f} MW<extra>Peak</extra>",
        )
    )

    demand.add_trace(
        go.Scatter(
            x=chart_frame["GRID_DATE_UTC"],
            y=chart_frame["MEAN_DEMAND_MW"],
            name="Daily mean demand",
            mode="lines",
            line={"color": SUCCESS, "width": 2},
            connectgaps=False,
            hovertemplate="%{y:,.2f} MW<extra>Mean</extra>",
        )
    )

    demand.update_layout(
        title="Historical Electricity Demand",
        xaxis_title="Grid date (UTC)",
        yaxis_title="Demand (MW)",
        hovermode="x unified",
    )

    demand.update_xaxes(
        rangeslider_visible=True,
        rangeslider_thickness=0.08,
    )

    st.plotly_chart(
        style_chart(demand, height=480),
        width="stretch",
    )

    st.caption(
        "Observed demand statistics may include incomplete days. "
        "Missing calendar dates are shown as gaps."
    )

    left, right = st.columns(2)

    with left:
        completeness_frame = pd.DataFrame(
            {
                "Status": ["Complete", "Incomplete"],
                "Days": [complete_days, incomplete_days],
            }
        )

        figure = px.pie(
            completeness_frame,
            names="Status",
            values="Days",
            color="Status",
            color_discrete_map={
                "Complete": SUCCESS,
                "Incomplete": WARNING,
            },
            hole=0.72,
            title="Demand Day Completeness",
        )

        figure.update_traces(textinfo="label+percent")

        figure.add_annotation(
            text=f"{completeness:.2f}%",
            x=0.5,
            y=0.5,
            showarrow=False,
            font={"size": 24},
        )

        st.plotly_chart(
            style_chart(figure, height=390),
            width="stretch",
        )

    with right:
        coverage = go.Figure(
            go.Scatter(
                x=chart_frame["GRID_DATE_UTC"],
                y=chart_frame["VALID_DEMAND_COVERAGE_PCT"],
                mode="lines",
                line={"color": SUCCESS, "width": 2},
                connectgaps=False,
                hovertemplate="%{y:.2f}%<extra>Coverage</extra>",
            )
        )

        coverage.update_layout(
            title="Daily Valid Demand Coverage",
            xaxis_title="Grid date (UTC)",
            yaxis_title="Coverage (%)",
        )

        coverage.update_yaxes(range=[0, 105])

        coverage.add_hline(
            y=100,
            line_dash="dash",
            line_color=WARNING,
        )

        st.plotly_chart(
            style_chart(
                coverage,
                height=390,
                show_legend=False,
            ),
            width="stretch",
        )

    st.subheader("Monthly Complete-Day Electricity Consumption")

    if not complete_frame.empty:
        monthly = complete_frame.assign(
            Month=complete_frame["GRID_DATE_UTC"].dt.to_period("M").astype(str)
        )

        monthly = monthly.groupby("Month", as_index=False)[
            "COMPLETE_DAILY_DEMAND_MWH"
        ].sum(min_count=1)

        monthly["Energy_GWh"] = monthly["COMPLETE_DAILY_DEMAND_MWH"] / 1000

        figure = px.bar(
            monthly,
            x="Month",
            y="Energy_GWh",
            title="Monthly Energy from Complete Days",
            labels={"Energy_GWh": "Energy (GWh)"},
            color_discrete_sequence=[PRIMARY],
        )

        st.plotly_chart(
            style_chart(
                figure,
                height=400,
                show_legend=False,
            ),
            width="stretch",
        )

        st.caption(
            "These totals exclude incomplete days and are not "
            "necessarily full-calendar-month consumption."
        )
    else:
        empty_state("No complete demand days available.")

    st.divider()
    st.subheader("Data Quality Exceptions")

    exceptions = frame.loc[
        ~complete_mask,
        [
            "GRID_DATE_UTC",
            "OBSERVED_HOURS",
            "VALID_DEMAND_HOURS",
            "EXPECTED_HOURS",
            "VALID_DEMAND_COVERAGE_PCT",
            "DAILY_COVERAGE_STATUS",
        ],
    ]

    if exceptions.empty:
        st.success("No incomplete demand days recorded.")
    else:
        st.dataframe(
            exceptions,
            hide_index=True,
            width="stretch",
        )

    with st.expander("Daily analytical records"):
        st.dataframe(
            frame,
            hide_index=True,
            width="stretch",
        )

    with st.expander("Data lineage and analytical governance"):
        st.write("Source: Snowflake / dbt analytical mart")
        st.code(
            "ENERGYGRID.DBT_DEV_MART.MART_DAILY_DEMAND_INTELLIGENCE",
            language="sql",
        )
        st.write(
            "Transfer run:",
            dataset["SOURCE_TRANSFER_RUN_ID"],
        )
        st.write(
            "Analytical rule version:",
            dataset["ANALYTICAL_RULE_VERSION"],
        )
        st.write(
            "Demand mart version:",
            dataset["DEMAND_MART_VERSION"],
        )
        st.write("Analytical grain: balancing authority per UTC day")
        st.write(
            "Available authorities:",
            dataset["AUTHORITIES"],
        )
        st.write(
            "Dataset records:",
            f"{dataset['RECORDS']:,}",
        )
        st.caption("Historical data | Read-only access | Five-minute analytical cache")

    render_advanced_energy(scope, authority)
