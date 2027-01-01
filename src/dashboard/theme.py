"""Central visual design system for EnergyGrid."""

import plotly.graph_objects as go

BACKGROUND = "#080E19"
SURFACE = "#111C2C"
BORDER = "#263448"

PRIMARY = "#38BDF8"
SUCCESS = "#2DD4BF"
WARNING = "#FBBF24"
CRITICAL = "#F87171"
AI_ACCENT = "#A78BFA"

TEXT = "#F1F5F9"
MUTED = "#94A3B8"

CHART_COLORS = (
    PRIMARY,
    SUCCESS,
    AI_ACCENT,
    WARNING,
    CRITICAL,
    "#60A5FA",
    "#F472B6",
    "#34D399",
)


def style_chart(
    figure: go.Figure,
    *,
    height: int = 380,
    show_legend: bool = True,
) -> go.Figure:
    """Apply consistent enterprise chart styling."""

    figure.update_layout(
        template="plotly_dark",
        paper_bgcolor=SURFACE,
        plot_bgcolor=SURFACE,
        colorway=list(CHART_COLORS),
        font={
            "family": "Arial, sans-serif",
            "size": 12,
            "color": TEXT,
        },
        title={
            "font": {"size": 16, "color": TEXT},
            "x": 0.02,
        },
        margin={"l": 45, "r": 25, "t": 65, "b": 45},
        height=height,
        showlegend=show_legend,
        legend={
            "orientation": "h",
            "y": -0.2,
            "font": {"color": MUTED},
        },
        hoverlabel={
            "bgcolor": SURFACE,
            "bordercolor": BORDER,
            "font_color": TEXT,
        },
    )

    figure.update_xaxes(
        gridcolor=BORDER,
        zeroline=False,
        tickfont={"color": MUTED},
        automargin=True,
    )

    figure.update_yaxes(
        gridcolor=BORDER,
        zeroline=False,
        tickfont={"color": MUTED},
        automargin=True,
    )

    return figure


STATUS_COLORS = {
    "SUCCEEDED": SUCCESS,
    "PASSED": SUCCESS,
    "RUNNING": PRIMARY,
    "FAILED": CRITICAL,
    "ERROR": CRITICAL,
    "WARNING": WARNING,
    "WARN": WARNING,
    "PENDING": MUTED,
    "QUEUED": MUTED,
    "CANCELLED": MUTED,
    "STALE": WARNING,
}
