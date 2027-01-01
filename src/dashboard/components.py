"""Reusable presentation components for EnergyGrid."""

from html import escape

import streamlit as st

from src.dashboard.theme import (
    AI_ACCENT,
    BORDER,
    CRITICAL,
    MUTED,
    PRIMARY,
    SUCCESS,
    SURFACE,
    TEXT,
    WARNING,
)

ACCENTS = {
    "primary": PRIMARY,
    "success": SUCCESS,
    "warning": WARNING,
    "critical": CRITICAL,
    "ai": AI_ACCENT,
}


def page_header(
    section: str,
    title: str,
    description: str,
) -> None:
    """Render a consistent dashboard page heading."""

    st.caption(section.upper())
    st.header(title)
    st.caption(description)
    st.divider()


def metric_card(
    label: str,
    value: str | int | float,
    description: str,
    accent: str = "primary",
) -> None:
    """Render a styled KPI card with escaped text."""

    color = ACCENTS.get(accent, PRIMARY)

    safe_label = escape(str(label))
    safe_value = escape(str(value))
    safe_description = escape(str(description))

    st.markdown(
        f"""
        <div style="
            background:{SURFACE};
            border:1px solid {BORDER};
            border-top:3px solid {color};
            border-radius:12px;
            padding:20px;
            min-height:150px;
            box-sizing:border-box;
        ">
            <div style="
                color:{MUTED};
                font-size:13px;
                font-weight:500;
            ">
                {safe_label}
            </div>
            <div style="
                color:{TEXT};
                font-size:34px;
                font-weight:700;
                margin:10px 0;
                font-variant-numeric:tabular-nums;
            ">
                {safe_value}
            </div>
            <div style="
                color:{MUTED};
                font-size:12px;
            ">
                {safe_description}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def empty_state(message: str) -> None:
    """Display an informative empty-data state."""

    st.info(message)


def status_indicator(
    label: str,
    healthy: bool,
) -> None:
    """Display a verified service status."""

    if healthy:
        st.success(label)
    else:
        st.warning(label)
