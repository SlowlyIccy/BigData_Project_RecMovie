"""
Dashboard Utilities — Reusable Chart Builders
ฟังก์ชันสร้าง Plotly charts ที่ใช้ซ้ำได้ทุกหน้า
"""
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd

# ──────────────────────────────────────────────
# Color scheme (สีม่วง-ชมพู gradient)
# ──────────────────────────────────────────────
COLORS = {
    "primary": "#6c63ff",
    "secondary": "#f857a6",
    "accent": "#00d2ff",
    "bg": "rgba(0,0,0,0)",
    "text": "#ffffff",
    "grid": "rgba(255,255,255,0.1)",
}

COLOR_SCALE = [
    "#6c63ff", "#7c74ff", "#8b85ff", "#9b96ff",
    "#f857a6", "#ff6b9d", "#ff7eb3", "#ff91c9",
    "#00d2ff", "#00e5ff", "#42f5ef", "#76f5c0",
]

DARK_TEMPLATE = dict(
    layout=dict(
        paper_bgcolor=COLORS["bg"],
        plot_bgcolor=COLORS["bg"],
        font=dict(color=COLORS["text"], family="Inter, sans-serif"),
        xaxis=dict(gridcolor=COLORS["grid"], zerolinecolor=COLORS["grid"]),
        yaxis=dict(gridcolor=COLORS["grid"], zerolinecolor=COLORS["grid"]),
        margin=dict(l=40, r=20, t=40, b=40),
    )
)


def bar_chart(df: pd.DataFrame, x: str, y: str, title: str = "",
              color: str = None, horizontal: bool = False, top_n: int = None) -> go.Figure:
    """สร้าง bar chart สวยๆ"""
    if top_n:
        df = df.head(top_n)

    if horizontal:
        fig = px.bar(df, x=y, y=x, orientation="h", title=title,
                     color=color or y, color_continuous_scale=COLOR_SCALE[:4])
    else:
        fig = px.bar(df, x=x, y=y, title=title,
                     color=color or y, color_continuous_scale=COLOR_SCALE[:4])

    fig.update_layout(**DARK_TEMPLATE["layout"])
    fig.update_traces(marker_line_width=0, opacity=0.9)
    return fig


def line_chart(df: pd.DataFrame, x: str, y: str, title: str = "",
               color: str = None) -> go.Figure:
    """สร้าง line chart สวยๆ"""
    fig = px.line(df, x=x, y=y, title=title, color=color,
                  color_discrete_sequence=COLOR_SCALE)
    fig.update_layout(**DARK_TEMPLATE["layout"])
    fig.update_traces(line_width=2.5)
    return fig


def donut_chart(df: pd.DataFrame, names: str, values: str,
                title: str = "") -> go.Figure:
    """สร้าง donut chart"""
    fig = px.pie(df, names=names, values=values, title=title,
                 color_discrete_sequence=COLOR_SCALE, hole=0.5)
    fig.update_layout(**DARK_TEMPLATE["layout"])
    fig.update_traces(textposition="inside", textinfo="percent+label",
                      textfont_size=11)
    return fig


def histogram(df: pd.DataFrame, x: str, title: str = "",
              nbins: int = 20) -> go.Figure:
    """สร้าง histogram"""
    fig = px.histogram(df, x=x, title=title, nbins=nbins,
                       color_discrete_sequence=[COLORS["primary"]])
    fig.update_layout(**DARK_TEMPLATE["layout"])
    return fig


def heatmap(df: pd.DataFrame, x: str, y: str, z: str,
            title: str = "") -> go.Figure:
    """สร้าง heatmap"""
    pivot = df.pivot_table(index=y, columns=x, values=z, aggfunc="mean")
    fig = px.imshow(pivot, title=title, color_continuous_scale="Viridis",
                    aspect="auto")
    fig.update_layout(**DARK_TEMPLATE["layout"])
    return fig


def scatter_chart(df: pd.DataFrame, x: str, y: str, title: str = "",
                  color: str = None, size: str = None) -> go.Figure:
    """สร้าง scatter plot"""
    fig = px.scatter(df, x=x, y=y, title=title, color=color, size=size,
                     color_discrete_sequence=COLOR_SCALE, opacity=0.7)
    fig.update_layout(**DARK_TEMPLATE["layout"])
    return fig


def radar_chart(categories: list, values: list, title: str = "") -> go.Figure:
    """สร้าง Radar / Spider Chart สำหรับแสดงรูปแบบข้อมูลแบบวงกลม"""
    import copy
    # ปิดวงให้ครบ
    cats = list(categories) + [categories[0]]
    vals = list(values) + [values[0]]

    fig = go.Figure()
    fig.add_trace(go.Scatterpolar(
        r=vals,
        theta=cats,
        fill="toself",
        fillcolor="rgba(108,99,255,0.25)",
        line=dict(color=COLORS["primary"], width=2.5),
        marker=dict(size=8, color=COLORS["secondary"]),
        name="จำนวน Ratings",
    ))
    layout = copy.deepcopy(DARK_TEMPLATE["layout"])
    layout.pop("xaxis", None)
    layout.pop("yaxis", None)
    fig.update_layout(
        **layout,
        title=title,
        polar=dict(
            bgcolor="rgba(0,0,0,0)",
            radialaxis=dict(
                visible=True, gridcolor=COLORS["grid"],
                tickfont=dict(color="rgba(255,255,255,0.5)"),
            ),
            angularaxis=dict(
                gridcolor=COLORS["grid"],
                tickfont=dict(color=COLORS["text"], size=13),
            ),
        ),
        showlegend=False,
    )
    return fig


def box_chart(df: pd.DataFrame, x: str, y: str, title: str = "",
              color: str = None) -> go.Figure:
    """สร้าง Box Plot สำหรับเปรียบเทียบการกระจายของค่าระหว่างกลุ่ม"""
    fig = px.box(df, x=x, y=y, title=title, color=color or x,
                 color_discrete_sequence=COLOR_SCALE)
    fig.update_layout(**DARK_TEMPLATE["layout"])
    fig.update_traces(marker=dict(opacity=0.6))
    return fig
