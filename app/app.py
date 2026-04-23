"""
S2P Control Tower - Databricks App
Source-to-Pay analytics and operational management
"""
import os
import re
import dash
from dash import html, dcc, Input, Output, State, callback, MATCH, ALL, no_update, dash_table
import dash_bootstrap_components as dbc
import dash_cytoscape as cyto
from dash.exceptions import PreventUpdate
import json
from datetime import datetime
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
import threading
import uuid
import time

# Thread-safe storage for streaming MAS requests
# Stores {request_id: {"status": str, "agent": str, "response": str, "complete": bool, "error": str}}
_mas_request_status = {}

# Load extra cytoscape layouts
cyto.load_extra_layouts()

# Set config for local development
if not os.environ.get("DATABRICKS_HOST"):
    os.environ['DATABRICKS_CONFIG_FILE'] = '/Users/amir.lyall/.databrickscfg'

# Import configuration and services
from config import Config
from src.services.lakebase_client import LakebaseClient
from src.services.document_client import DocumentClient

# Initialize clients
lakebase_client = LakebaseClient()
document_client = DocumentClient()

# Google Fonts
GOOGLE_FONTS = "https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap"

# Initialize the Dash app
app = dash.Dash(
    __name__,
    external_stylesheets=[dbc.themes.BOOTSTRAP, dbc.icons.FONT_AWESOME, GOOGLE_FONTS],
    suppress_callback_exceptions=True,
    title="S2P Control Tower"
)

# Override default body background
app.index_string = '''
<!DOCTYPE html>
<html>
    <head>
        {%metas%}
        <title>{%title%}</title>
        {%favicon%}
        {%css%}
        <style>
            html, body, #react-entry-point, ._dash-loading, .dash-spinner-container {
                margin: 0 !important;
                padding: 0 !important;
                background: white !important;
                background-color: white !important;
            }
            html { height: auto !important; min-height: 100vh; }
            body {
                overflow-x: hidden !important;
                overflow-y: scroll !important;
                height: auto !important;
                min-height: 100vh;
            }
            #page-content { padding-bottom: 4rem; }
            /* Hover effects for cards */
            .resource-card:hover, .home-card:hover {
                transform: translateY(-2px);
                box-shadow: 0 4px 12px rgba(0,0,0,0.15) !important;
            }
        </style>
    </head>
    <body style="background: white !important;">
        {%app_entry%}
        <footer>
            {%config%}
            {%scripts%}
            {%renderer%}
        </footer>
    </body>
</html>
'''

server = app.server

# Professional Color Palette (based on navy sidebar)
COLOR_DARK = "#1B3A5F"      # Primary navy (sidebar, headers, buttons)
COLOR_MEDIUM = "#2D5A87"    # Secondary navy (hover states)
COLOR_LIGHT = "#F1F5F9"     # Light gray background
COLOR_ACCENT = "#3B82F6"    # Blue accent

# Status Colors (muted, professional)
COLOR_SUCCESS = "#047857"   # Muted emerald (low risk, success)
COLOR_WARNING = "#B45309"   # Muted amber (medium risk, warning)
COLOR_DANGER = "#B91C1C"    # Muted red (high risk, danger)
COLOR_INFO = "#1E40AF"      # Muted blue (info)
COLOR_MUTED = "#64748B"     # Slate gray (secondary text)

# Databricks workspace URL and resource IDs (from Config for portability)
WORKSPACE_URL = Config.WORKSPACE_HOST
DASHBOARD_ID = Config.DASHBOARD_ID
WORKSPACE_ORG_ID = Config.WORKSPACE_ORG_ID
GENIE_SPACE_ID = Config.GENIE_SPACE_ID
PIPELINE_ID = Config.PIPELINE_ID
CATALOG_NAME = Config.CATALOG
GOLD_SCHEMA = Config.GOLD_SCHEMA
BRONZE_SCHEMA = Config.BRONZE_SCHEMA
SILVER_SCHEMA = Config.SILVER_SCHEMA
OPERATIONAL_SCHEMA = Config.OPERATIONAL_SCHEMA
MODEL_ENDPOINT = Config.MODEL_ENDPOINT_NAME
MAS_ENDPOINT = Config.MAS_ENDPOINT_NAME
KA_TILE_ID = Config.KA_TILE_ID
APP_NAME = os.getenv("S2P_APP_NAME", "s2p-control-tower")

# Lakebase connection info (from Config for portability)
LAKEBASE_PROJECT = Config.LAKEBASE_PROJECT_NAME
LAKEBASE_PROJECT_ID = Config.LAKEBASE_PROJECT_ID
LAKEBASE_BRANCH_ID = Config.LAKEBASE_BRANCH_ID
LAKEBASE_SCHEMA = Config.LAKEBASE_SCHEMA

def resource_link(table_path: str, label: str = None, icon: str = "fa-external-link-alt") -> html.A:
    """
    Create a small link to a Databricks resource (Unity Catalog table, volume, etc.)

    Args:
        table_path: Full table path like "{CATALOG_NAME}.{GOLD_SCHEMA}.supplier_compliance_status"
                   or "lakebase:s2p_operations.audit_log" for Lakebase tables
        label: Optional label text (defaults to just icon)
        icon: FontAwesome icon class

    Returns:
        html.A element with link to Databricks resource
    """
    if table_path.startswith("lakebase:"):
        # Lakebase (PostgreSQL) table - link to Lakebase table browser
        schema_table = table_path.replace("lakebase:", "")
        url = f"{WORKSPACE_URL}/lakebase/projects/{LAKEBASE_PROJECT_ID}/branches/{LAKEBASE_BRANCH_ID}/tables"
    elif table_path.startswith("volume:"):
        # Volume path
        vol_path = table_path.replace("volume:", "")
        url = f"{WORKSPACE_URL}/explore/data/volumes/{vol_path.replace('.', '/')}"
    elif table_path.startswith("model:"):
        # Model serving endpoint
        endpoint_name = table_path.replace("model:", "")
        url = f"{WORKSPACE_URL}/ml/endpoints/{endpoint_name}"
    elif table_path.startswith("pipeline:"):
        # DLT/Lakeflow pipeline
        pipeline_id = table_path.replace("pipeline:", "")
        url = f"{WORKSPACE_URL}/pipelines/{pipeline_id}"
    elif table_path.startswith("genie:"):
        # Genie space
        space_id = table_path.replace("genie:", "")
        url = f"{WORKSPACE_URL}/genie/rooms/{space_id}"
    elif table_path.startswith("dashboard:"):
        # AI/BI Dashboard
        dash_id = table_path.replace("dashboard:", "")
        url = f"{WORKSPACE_URL}/dashboardsv3/{dash_id}"
    else:
        # Unity Catalog table
        parts = table_path.split(".")
        url = f"{WORKSPACE_URL}/explore/data/{'/'.join(parts)}"

    content = [html.I(className=f"fas {icon} me-1")]
    if label:
        content.append(html.Span(label))

    # Custom tooltip based on resource type
    if table_path.startswith("lakebase:"):
        schema_table = table_path.replace("lakebase:", "")
        tooltip = f"Lakebase PostgreSQL: {schema_table}"
    else:
        tooltip = f"View in Databricks: {table_path}"

    return html.A(
        content,
        href=url,
        target="_blank",
        className="text-decoration-none small",
        style={"color": COLOR_ACCENT, "opacity": "0.8"},
        title=tooltip
    )

# Styles
APP_STYLE = {
    "fontFamily": "'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif",
    "fontSize": "14px",
    "color": "#1a1a2e",
    "background": "white",
    "minHeight": "100vh",
    "overflowX": "hidden",
}

SIDEBAR_STYLE = {
    "position": "fixed",
    "top": 0,
    "left": 0,
    "bottom": 0,
    "width": "16rem",
    "padding": "2rem 1rem",
    "backgroundColor": COLOR_DARK,
    "color": "white",
}

CONTENT_STYLE = {
    "marginLeft": "16rem",
    "padding": "2rem",
    "paddingBottom": "4rem",  # Extra space at bottom for scrolling
    "background": "white",
    "minHeight": "100vh",
    "overflowY": "auto",
}

# Sidebar navigation items
NAV_ITEMS = [
    {"icon": "fa-home", "text": "Home", "href": "/"},
    {"icon": "fa-chart-pie", "text": "Spend Dashboard", "href": "/dashboard"},
    {"icon": "fa-exclamation-triangle", "text": "Supplier Risk", "href": "/risk"},
    {"icon": "fa-check-circle", "text": "Payment Approvals", "href": "/approvals"},
    {"icon": "fa-file-invoice", "text": "Invoice Matching", "href": "/matching"},
    {"icon": "fa-file-contract", "text": "Compliance Intel", "href": "/compliance"},
    {"icon": "fa-robot", "text": "AI Assistant", "href": "/assistant"},
    {"icon": "fa-comments", "text": "Genie Analytics", "href": "/genie"},
    {"icon": "fa-history", "text": "Audit Log", "href": "/audit"},
    {"icon": "fa-project-diagram", "text": "Architecture", "href": "/architecture"},
]

sidebar = html.Div([
    html.H4("S2P Control Tower", className="text-white mb-4", style={"fontWeight": "600"}),
    html.Hr(style={"borderColor": "#ffffff50"}),
    html.Div([
        html.Div(
            dcc.Link(
                [html.I(className=f"fas {item['icon']} me-2"), item["text"]],
                href=item["href"],
                id={"type": "nav-link", "href": item["href"]},
                className="nav-link text-white d-block py-2 px-3",
                style={"textDecoration": "none", "borderRadius": "0.375rem"}
            ),
            className="nav-item mb-1"
        )
        for item in NAV_ITEMS
    ], className="nav flex-column", id="nav-links-container"),
    html.Hr(style={"borderColor": "#ffffff50", "marginTop": "2rem"}),
    html.Div([
        html.Small("Powered by", className="text-muted"),
        html.Br(),
        html.Small("Databricks + AI", className="text-white")
    ])
], style=SIDEBAR_STYLE)

content = html.Div(id="page-content", style=CONTENT_STYLE)

app.layout = html.Div([
    dcc.Location(id="url", refresh=False),  # Client-side navigation only
    sidebar,
    content,
    # All stores in main layout to persist across page changes
    dcc.Store(id="session-store", storage_type="session"),
    dcc.Store(id="supplier-data-store"),       # Risk page supplier data
    dcc.Store(id="selected-exception-store"),   # Matching page selected exception
    dcc.Store(id="selected-escalation-store"),  # Matching page selected escalation
    dcc.Store(id="current-page-store"),        # Track current page to prevent race conditions
    dcc.Store(id="risk-results-store"),  # Persist risk scores across navigation (memory storage)
    dcc.Store(id="ai-explanation-store"),  # Persist AI explanation across navigation (memory storage)
    dcc.Store(id="pending-scenario-change"),  # Store pending changes when confirmation needed
    dcc.Store(id="previous-scenario-values"),  # Store previous values for restore on cancel
    dcc.Download(id="download-ai-report"),  # Download component for AI risk report

    # Confirmation Modal for scenario changes after AI summary
    dbc.Modal([
        dbc.ModalHeader(dbc.ModalTitle([
            html.I(className="fas fa-exclamation-triangle me-2 text-warning"),
            "Confirm Scenario Change"
        ]), close_button=True),
        dbc.ModalBody([
            html.P("Modifying the custom scenario will invalidate the existing AI summary results and they will need to be recalculated."),
            html.P("Do you want to proceed?", className="fw-bold"),
        ]),
        dbc.ModalFooter([
            dbc.Button("Cancel", id="scenario-change-cancel", color="secondary", outline=True, className="me-2"),
            dbc.Button("Proceed", id="scenario-change-confirm", color="primary"),
        ]),
    ], id="scenario-change-modal", is_open=False, centered=True),
], style=APP_STYLE)


# ==================== HOME PAGE ====================
def create_home_page():
    """Home page with gradient hero, alerts, and enhanced cards"""

    # Card style helper with icon background - entire card is clickable
    def action_card(icon, title, description, href, color, badge_text=None, external=False):
        icon_bg_color = f"{color}15"  # 15% opacity version
        card_style = {
            "border": "none",
            "borderRadius": "12px",
            "transition": "transform 0.2s ease, box-shadow 0.2s ease",
            "cursor": "pointer",
        }
        return html.A(
            dbc.Card([
                dbc.CardBody([
                    # Icon with colored background
                    html.Div([
                        html.Div([
                            html.I(className=f"fas {icon} fa-lg", style={"color": color}),
                        ], style={
                            "width": "48px", "height": "48px", "borderRadius": "12px",
                            "backgroundColor": icon_bg_color, "display": "flex",
                            "alignItems": "center", "justifyContent": "center"
                        }),
                        # Badge if provided
                        dbc.Badge(badge_text, color="danger", pill=True,
                                  style={"position": "absolute", "top": "12px", "right": "12px"}) if badge_text else None,
                    ], className="mb-3", style={"position": "relative"}),
                    html.Div([
                        html.H6(title, className="mb-0", style={"fontWeight": "600", "color": "#1e293b"}),
                        html.I(className="fas fa-external-link-alt", style={
                            "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                        }),
                    ], style={"display": "flex", "alignItems": "center", "marginBottom": "4px"}),
                    html.P(description, className="text-muted small mb-0", style={"minHeight": "36px"}),
                ], style={"padding": "1.25rem"})
            ], className="h-100 shadow-sm home-card", style=card_style),
            href=href, target="_blank" if external else "_self", style={"textDecoration": "none"}
        )

    return html.Div([
        # Gradient Hero Section
        html.Div([
            html.Div([
                # Welcome message with date
                html.Div([
                    html.Span("Welcome back", style={"color": "rgba(255,255,255,0.8)", "fontSize": "0.9rem"}),
                    html.Span(" • ", style={"color": "rgba(255,255,255,0.5)"}),
                    html.Span(datetime.now().strftime("%B %d, %Y"),
                              style={"color": "rgba(255,255,255,0.8)", "fontSize": "0.9rem"}),
                ], className="mb-2"),
                html.H1("S2P Control Tower", className="mb-2",
                        style={"fontWeight": "700", "color": "white", "fontSize": "2.5rem"}),
                html.P("Source-to-Pay analytics and operational management",
                       style={"color": "rgba(255,255,255,0.9)", "fontSize": "1.1rem", "marginBottom": "0"}),
            ], className="text-center"),
        ], style={
            "background": "linear-gradient(135deg, #1B3A5F 0%, #2D5A87 50%, #3B82F6 100%)",
            "padding": "2.5rem 2rem",
            "borderRadius": "16px",
            "marginBottom": "1.5rem",
        }),

        # Attention Alerts Banner
        html.Div(id="home-alerts-banner", className="mb-4"),

        # Quick Actions Section
        html.Div([
            html.H5("Quick Actions", className="mb-3", style={"fontWeight": "600", "color": COLOR_DARK}),
            # Row 1: Spend Dashboard, Supplier Risk, Payment Approvals, Invoice Matching
            dbc.Row([
                dbc.Col(action_card("fa-chart-pie", "Spend Dashboard",
                                    "Analyze spend by category, supplier, and region",
                                    "/dashboard", COLOR_DARK), md=6, lg=3, className="mb-3"),
                dbc.Col(action_card("fa-shield-alt", "Supplier Risk",
                                    "Score suppliers using ML risk assessment",
                                    "/risk", "#6366f1"), md=6, lg=3, className="mb-3"),
                dbc.Col(action_card("fa-check-double", "Payment Approvals",
                                    "Review and approve pending payments",
                                    "/approvals", COLOR_SUCCESS), md=6, lg=3, className="mb-3"),
                dbc.Col(action_card("fa-file-contract", "Invoice Matching",
                                    "Review 3-way match exceptions",
                                    "/matching", COLOR_WARNING), md=6, lg=3, className="mb-3"),
            ]),
            # Row 2: Compliance Intel, Genie Analytics, Audit Log, Architecture
            dbc.Row([
                dbc.Col(action_card("fa-robot", "Compliance Intel",
                                    "AI-powered document analysis",
                                    "/compliance", "#0ea5e9"), md=6, lg=3, className="mb-3"),
                dbc.Col(action_card("fa-comments", "Genie Analytics",
                                    "Ask natural language questions",
                                    "/genie", "#f59e0b"), md=6, lg=3, className="mb-3"),
                dbc.Col(action_card("fa-history", "Audit Log",
                                    "Track all actions and changes",
                                    "/audit", COLOR_MUTED), md=6, lg=3, className="mb-3"),
                dbc.Col(action_card("fa-sitemap", "Architecture",
                                    "View system architecture diagram",
                                    "/architecture", "#64748b"), md=6, lg=3, className="mb-3"),
            ]),
        ], className="mb-4"),

        # Databricks Resources - compact tiles with hover animation
        html.Div([
            html.H5("Databricks Resources", className="mb-2", style={"fontWeight": "600", "color": COLOR_DARK}),
            dbc.Row([
                dbc.Col(html.A(
                    dbc.Card([
                        dbc.CardBody([
                            html.Div([
                                html.I(className="fas fa-project-diagram", style={"color": COLOR_DANGER, "fontSize": "1rem"}),
                            ], style={
                                "width": "32px", "height": "32px", "borderRadius": "8px",
                                "backgroundColor": f"{COLOR_DANGER}15", "display": "inline-flex",
                                "alignItems": "center", "justifyContent": "center", "marginRight": "10px"
                            }),
                            html.Span("Lakeflow Pipeline", style={"fontWeight": "600", "fontSize": "0.9rem", "color": "#1e293b"}),
                            html.I(className="fas fa-external-link-alt", style={
                                "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                            }),
                        ], style={"padding": "0.6rem 0.8rem", "display": "flex", "alignItems": "center"})
                    ], className="shadow-sm resource-card", style={
                        "border": "none", "borderRadius": "8px",
                        "transition": "transform 0.2s ease, box-shadow 0.2s ease", "cursor": "pointer"
                    }),
                    href=f"{WORKSPACE_URL}/pipelines/{PIPELINE_ID}", target="_blank", style={"textDecoration": "none"}
                ), md=6, lg=3, className="mb-2"),

                dbc.Col(html.A(
                    dbc.Card([
                        dbc.CardBody([
                            html.Div([
                                html.I(className="fas fa-chart-bar", style={"color": COLOR_MEDIUM, "fontSize": "1rem"}),
                            ], style={
                                "width": "32px", "height": "32px", "borderRadius": "8px",
                                "backgroundColor": f"{COLOR_MEDIUM}15", "display": "inline-flex",
                                "alignItems": "center", "justifyContent": "center", "marginRight": "10px"
                            }),
                            html.Span("AI/BI Dashboard", style={"fontWeight": "600", "fontSize": "0.9rem", "color": "#1e293b"}),
                            html.I(className="fas fa-external-link-alt", style={
                                "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                            }),
                        ], style={"padding": "0.6rem 0.8rem", "display": "flex", "alignItems": "center"})
                    ], className="shadow-sm resource-card", style={
                        "border": "none", "borderRadius": "8px",
                        "transition": "transform 0.2s ease, box-shadow 0.2s ease", "cursor": "pointer"
                    }),
                    href=f"{WORKSPACE_URL}/sql/dashboardsv3/{DASHBOARD_ID}", target="_blank", style={"textDecoration": "none"}
                ), md=6, lg=3, className="mb-2"),

                dbc.Col(html.A(
                    dbc.Card([
                        dbc.CardBody([
                            html.Div([
                                html.I(className="fas fa-brain", style={"color": COLOR_SUCCESS, "fontSize": "1rem"}),
                            ], style={
                                "width": "32px", "height": "32px", "borderRadius": "8px",
                                "backgroundColor": f"{COLOR_SUCCESS}15", "display": "inline-flex",
                                "alignItems": "center", "justifyContent": "center", "marginRight": "10px"
                            }),
                            html.Span("Risk Model", style={"fontWeight": "600", "fontSize": "0.9rem", "color": "#1e293b"}),
                            html.I(className="fas fa-external-link-alt", style={
                                "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                            }),
                        ], style={"padding": "0.6rem 0.8rem", "display": "flex", "alignItems": "center"})
                    ], className="shadow-sm resource-card", style={
                        "border": "none", "borderRadius": "8px",
                        "transition": "transform 0.2s ease, box-shadow 0.2s ease", "cursor": "pointer"
                    }),
                    href=f"{WORKSPACE_URL}/ml/endpoints/{MODEL_ENDPOINT}", target="_blank", style={"textDecoration": "none"}
                ), md=6, lg=3, className="mb-2"),

                dbc.Col(html.A(
                    dbc.Card([
                        dbc.CardBody([
                            html.Div([
                                html.I(className="fas fa-database", style={"color": "#64748b", "fontSize": "1rem"}),
                            ], style={
                                "width": "32px", "height": "32px", "borderRadius": "8px",
                                "backgroundColor": "#64748b15", "display": "inline-flex",
                                "alignItems": "center", "justifyContent": "center", "marginRight": "10px"
                            }),
                            html.Span("Unity Catalog", style={"fontWeight": "600", "fontSize": "0.9rem", "color": "#1e293b"}),
                            html.I(className="fas fa-external-link-alt", style={
                                "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                            }),
                        ], style={"padding": "0.6rem 0.8rem", "display": "flex", "alignItems": "center"})
                    ], className="shadow-sm resource-card", style={
                        "border": "none", "borderRadius": "8px",
                        "transition": "transform 0.2s ease, box-shadow 0.2s ease", "cursor": "pointer"
                    }),
                    href=f"{WORKSPACE_URL}/explore/data/{CATALOG_NAME}", target="_blank", style={"textDecoration": "none"}
                ), md=6, lg=3, className="mb-2"),

                dbc.Col(html.A(
                    dbc.Card([
                        dbc.CardBody([
                            html.Div([
                                html.I(className="fas fa-server", style={"color": "#8b5cf6", "fontSize": "1rem"}),
                            ], style={
                                "width": "32px", "height": "32px", "borderRadius": "8px",
                                "backgroundColor": "#8b5cf615", "display": "inline-flex",
                                "alignItems": "center", "justifyContent": "center", "marginRight": "10px"
                            }),
                            html.Span("Lakebase PostgreSQL", style={"fontWeight": "600", "fontSize": "0.9rem", "color": "#1e293b"}),
                            html.I(className="fas fa-external-link-alt", style={
                                "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                            }),
                        ], style={"padding": "0.6rem 0.8rem", "display": "flex", "alignItems": "center"})
                    ], className="shadow-sm resource-card", style={
                        "border": "none", "borderRadius": "8px",
                        "transition": "transform 0.2s ease, box-shadow 0.2s ease", "cursor": "pointer"
                    }),
                    href=f"{WORKSPACE_URL}/lakebase/projects/{LAKEBASE_PROJECT_ID}/branches/{LAKEBASE_BRANCH_ID}/tables", target="_blank", style={"textDecoration": "none"}
                ), md=6, lg=3, className="mb-2"),

                dbc.Col(html.A(
                    dbc.Card([
                        dbc.CardBody([
                            html.Div([
                                html.I(className="fas fa-comments", style={"color": "#f59e0b", "fontSize": "1rem"}),
                            ], style={
                                "width": "32px", "height": "32px", "borderRadius": "8px",
                                "backgroundColor": "#f59e0b15", "display": "inline-flex",
                                "alignItems": "center", "justifyContent": "center", "marginRight": "10px"
                            }),
                            html.Span("Genie Space", style={"fontWeight": "600", "fontSize": "0.9rem", "color": "#1e293b"}),
                            html.I(className="fas fa-external-link-alt", style={
                                "color": "#94a3b8", "fontSize": "0.75rem", "marginLeft": "auto"
                            }),
                        ], style={"padding": "0.6rem 0.8rem", "display": "flex", "alignItems": "center"})
                    ], className="shadow-sm resource-card", style={
                        "border": "none", "borderRadius": "8px",
                        "transition": "transform 0.2s ease, box-shadow 0.2s ease", "cursor": "pointer"
                    }),
                    href=f"{WORKSPACE_URL}/genie/rooms/{GENIE_SPACE_ID}", target="_blank", style={"textDecoration": "none"}
                ), md=6, lg=3, className="mb-2"),
            ]),
        ]),
    ])


# ==================== DASHBOARD PAGE ====================
def create_dashboard_page():
    """Embedded Databricks AI/BI Dashboard"""
    return html.Div([
        dbc.Row([
            dbc.Col([
                html.H2("Spend Analytics Dashboard", className="mb-0",
                        style={"fontWeight": "600", "color": COLOR_DARK}),
            ]),
            dbc.Col([
                html.A(
                    dbc.Button([html.I(className="fas fa-external-link-alt me-2"), "Open in Databricks"],
                               color="secondary", size="sm"),
                    href=f"{WORKSPACE_URL}/sql/dashboardsv3/{DASHBOARD_ID}",
                    target="_blank"
                )
            ], width="auto", className="d-flex align-items-center"),
        ], className="mb-3 align-items-center"),

        html.Iframe(
            src=f"{WORKSPACE_URL}/embed/dashboardsv3/{DASHBOARD_ID}?o={WORKSPACE_ORG_ID}",
            width="100%",
            height="600",
            style={
                "border": "none",
                "borderRadius": "8px",
                "minHeight": "calc(100vh - 150px)",
            }
        )
    ])


# ==================== RISK SCORING PAGE ====================
def create_risk_scoring_page():
    """Interactive supplier risk scoring with side-by-side comparison"""
    return html.Div([
        html.H2("Supplier Risk Scoring", className="mb-2", style={"fontWeight": "600", "color": COLOR_DARK}),
        html.P("Compare existing suppliers with custom scenarios using the ML risk scoring model.",
               className="text-muted mb-4"),

        dbc.Row([
            # LEFT PANEL: Existing Supplier
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-building me-2"),
                        html.Span("Existing Supplier", style={"fontWeight": "600"}),
                        html.Span([
                            resource_link(f"{CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors", "Risk Data", "fa-table"),
                        ], className="ms-auto"),
                    ], style={"backgroundColor": "#e0f2fe", "display": "flex", "alignItems": "center"}),
                    dbc.CardBody([
                        dbc.Label("Select Supplier", className="fw-bold small"),
                        dcc.Dropdown(
                            id="existing-supplier-dropdown",
                            placeholder="Choose a supplier to compare...",
                            className="mb-3"
                        ),
                        html.Div(id="existing-supplier-metrics", children=[
                            html.P("Select a supplier to view their current metrics",
                                   className="text-muted text-center py-4")
                        ])
                    ])
                ], className="shadow-sm h-100", style={"border": "2px solid #0ea5e9"})
            ], md=6),

            # RIGHT PANEL: Custom/New Supplier
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-sliders-h me-2"),
                        "Custom Scenario"
                    ], style={"fontWeight": "600", "backgroundColor": "#fef3c7"}),
                    dbc.CardBody([
                        # Supplier ID
                        dbc.Label("Scenario Name", className="fw-bold small"),
                        dbc.Input(id="risk-supplier-id", type="text", value="New Supplier",
                                  placeholder="e.g., New Supplier", className="mb-3", size="sm"),

                        # On-Time Delivery
                        dbc.Label("On-Time Delivery %", className="fw-bold small"),
                        dbc.Row([
                            dbc.Col(dcc.Slider(id="risk-otd", min=0, max=100, step=1, value=85,
                                               marks={0: "0%", 50: "50%", 100: "100%"}), width=9),
                            dbc.Col(dbc.Input(id="risk-otd-input", type="number", min=0, max=100,
                                              value=85, size="sm"), width=3),
                        ], className="mb-2 align-items-center"),

                        # Quality Score
                        dbc.Label("Quality Score", className="fw-bold small"),
                        dbc.Row([
                            dbc.Col(dcc.Slider(id="risk-quality", min=0, max=100, step=1, value=78,
                                               marks={0: "0", 50: "50", 100: "100"}), width=9),
                            dbc.Col(dbc.Input(id="risk-quality-input", type="number", min=0, max=100,
                                              value=78, size="sm"), width=3),
                        ], className="mb-2 align-items-center"),

                        # Invoice Accuracy
                        dbc.Label("Invoice Accuracy %", className="fw-bold small"),
                        dbc.Row([
                            dbc.Col(dcc.Slider(id="risk-invoice-accuracy", min=0, max=100, step=1, value=92,
                                               marks={0: "0%", 50: "50%", 100: "100%"}), width=9),
                            dbc.Col(dbc.Input(id="risk-invoice-input", type="number", min=0, max=100,
                                              value=92, size="sm"), width=3),
                        ], className="mb-2 align-items-center"),

                        # Payment Terms
                        dbc.Label("Payment Terms (Days)", className="fw-bold small"),
                        dbc.Row([
                            dbc.Col(dcc.Slider(id="risk-payment-terms", min=15, max=120, step=1, value=60,
                                               marks={15: "15", 30: "30", 60: "60", 90: "90", 120: "120"}), width=9),
                            dbc.Col(dbc.Input(id="risk-payment-input", type="number", min=15, max=120,
                                              value=60, size="sm"), width=3),
                        ], className="mb-2 align-items-center"),

                        # Contract Compliance
                        dbc.Label("Contract Compliance %", className="fw-bold small"),
                        dbc.Row([
                            dbc.Col(dcc.Slider(id="risk-compliance", min=0, max=100, step=1, value=88,
                                               marks={0: "0%", 50: "50%", 100: "100%"}), width=9),
                            dbc.Col(dbc.Input(id="risk-compliance-input", type="number", min=0, max=100,
                                              value=88, size="sm"), width=3),
                        ], className="mb-3 align-items-center"),
                    ])
                ], className="shadow-sm h-100", style={"border": f"2px solid {COLOR_WARNING}"})
            ], md=6),
        ], className="mb-3"),

        # Compare and Reset Buttons
        dbc.Row([
            dbc.Col([
                dbc.Button([html.I(className="fas fa-balance-scale me-2"), "Compare Risk Scores"],
                           id="score-supplier-btn", color="primary", size="lg", className="w-100",
                           style={"backgroundColor": COLOR_DARK, "borderColor": COLOR_DARK}),
            ], md=5),
            dbc.Col([
                dbc.Button([html.I(className="fas fa-undo me-2"), "Reset"],
                           id="reset-risk-btn", color="secondary", size="lg", className="w-100",
                           outline=True),
            ], md=2),
        ], className="mb-4 justify-content-center"),

        # Results Panel - Side by Side (with loading indicator for cold start)
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-chart-bar me-2"),
                        html.Span("Risk Assessment Comparison", style={"fontWeight": "600"}),
                        html.Span([
                            resource_link(f"model:{MODEL_ENDPOINT}", "Model Serving", "fa-brain"),
                        ], className="ms-auto"),
                    ], style={"display": "flex", "alignItems": "center"}),
                    dcc.Loading(
                        id="risk-loading",
                        type="circle",
                        color=COLOR_DARK,
                        children=[
                            dbc.CardBody(id="risk-results", children=[
                                html.Div([
                                    html.I(className="fas fa-balance-scale fa-3x text-muted mb-3"),
                                    html.P("Select an existing supplier and click 'Compare Risk Scores' to see side-by-side results",
                                           className="text-muted text-center")
                                ], className="text-center py-4")
                            ])
                        ],
                        # Custom loading message for cold start
                        fullscreen=False,
                    )
                ], className="shadow-sm", style={"border": "1px solid #e2e8f0"})
            ], width=12),
        ]),

        # AI Explain Button
        dbc.Row([
            dbc.Col([
                dbc.Button([html.I(className="fas fa-robot me-2"), "Explain Risk with AI"],
                           id="explain-risk-btn", color="secondary", size="md", className="w-100",
                           style={"backgroundColor": "#8b5cf6", "borderColor": "#8b5cf6"}),
            ], md={"size": 4, "offset": 4}),
        ], className="mt-3"),

        # AI Explanation Output (with loading indicator below button)
        dbc.Row([
            dbc.Col([
                dcc.Loading(
                    id="ai-explain-loading",
                    type="default",
                    color="#8b5cf6",
                    parent_className="loading-wrapper",
                    parent_style={"minHeight": "50px"},
                    children=[
                        html.Div(id="ai-explanation-output", className="mt-4")
                    ]
                )
            ], width=12),
        ], className="mt-2"),

        # Model Info
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        dbc.Row([
                            dbc.Col([html.I(className="fas fa-brain fa-lg me-3", style={"color": COLOR_SUCCESS})],
                                    width="auto", className="d-flex align-items-center"),
                            dbc.Col([
                                html.H6("Model Serving Endpoint", className="mb-0", style={"fontWeight": "600"}),
                                html.Small(f"Endpoint: {MODEL_ENDPOINT} | Model: {Config.get_model_registered_name()}",
                                           className="text-muted"),
                            ]),
                            dbc.Col([
                                dbc.Button("View in Databricks", color="secondary", size="sm",
                                           href=f"{WORKSPACE_URL}/ml/endpoints/{MODEL_ENDPOINT}",
                                           target="_blank", external_link=True)
                            ], width="auto", className="d-flex align-items-center"),
                        ])
                    ], style={"padding": "0.75rem 1rem"})
                ], className="shadow-sm", style={"border": "1px solid #e2e8f0"})
            ], width=12),
        ], className="mt-4"),

        # Hidden interval to trigger restore after page load
        dcc.Interval(id="risk-restore-trigger", interval=100, n_intervals=0, max_intervals=1),
    ])


# ==================== APPROVALS PAGE ====================
def create_approvals_page():
    """Payment approvals page with early pay optimization and budget context"""
    return html.Div([
        html.H2("Payment Approvals", className="mb-2", style={"fontWeight": "600", "color": COLOR_DARK}),
        html.P("Optimize cash flow with early pay discounts and budget-aware prioritization",
               className="text-muted mb-4"),

        # KPI Summary Cards
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.Div([
                            html.I(className="fas fa-clock fa-2x", style={"color": COLOR_WARNING}),
                        ], className="float-end"),
                        html.H6("Pending Approvals", className="text-muted mb-1", id="tooltip-pending-approvals", style={"cursor": "help"}),
                        html.H3(id="kpi-pending-count", children="—", className="mb-0"),
                        html.Small(id="kpi-pending-amount", children="", className="text-muted"),
                    ])
                ], className="shadow-sm h-100"),
                dbc.Tooltip(
                    "Invoices and purchase orders awaiting manager approval before payment can be processed. High numbers may indicate bottlenecks in the approval workflow.",
                    target="tooltip-pending-approvals", placement="bottom"
                ),
            ], width=3),
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.Div([
                            html.I(className="fas fa-exclamation-triangle fa-2x", style={"color": COLOR_DANGER}),
                        ], className="float-end"),
                        html.H6("Urgent / Past Due", className="text-muted mb-1", id="tooltip-urgent-past-due", style={"cursor": "help"}),
                        html.H3(id="kpi-urgent-count", children="—", className="mb-0", style={"color": COLOR_DANGER}),
                        html.Small(id="kpi-urgent-amount", children="", className="text-muted"),
                    ])
                ], className="shadow-sm h-100"),
                dbc.Tooltip(
                    "Payments that have exceeded their due date or are at risk of missing early payment discount deadlines. These require immediate attention to avoid late fees or lost savings.",
                    target="tooltip-urgent-past-due", placement="bottom"
                ),
            ], width=3),
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.Div([
                            html.I(className="fas fa-piggy-bank fa-2x", style={"color": COLOR_SUCCESS}),
                        ], className="float-end"),
                        html.H6("Early Pay Savings", className="text-muted mb-1", id="tooltip-early-pay", style={"cursor": "help"}),
                        html.H3(id="kpi-discount-savings", children="—", className="mb-0", style={"color": COLOR_SUCCESS}),
                        html.Small(id="kpi-discount-count", children="", className="text-muted"),
                    ])
                ], className="shadow-sm h-100"),
                dbc.Tooltip(
                    "Potential savings from paying invoices early (e.g., '2/10 Net 30' means 2% discount if paid within 10 days). Capturing these discounts improves cash efficiency.",
                    target="tooltip-early-pay", placement="bottom"
                ),
            ], width=3),
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.Div([
                            html.I(className="fas fa-chart-pie fa-2x", style={"color": COLOR_INFO}),
                        ], className="float-end"),
                        html.H6("Budget Utilization", className="text-muted mb-1", id="tooltip-budget-util", style={"cursor": "help"}),
                        html.H3(id="kpi-budget-pct", children="—", className="mb-0"),
                        html.Small(id="kpi-budget-remaining", children="", className="text-muted"),
                    ])
                ], className="shadow-sm h-100"),
                dbc.Tooltip(
                    "Percentage of allocated procurement budget spent. Track spending against budget limits to prevent overspending and optimize cash flow planning.",
                    target="tooltip-budget-util", placement="bottom"
                ),
            ], width=3),
        ], className="mb-4"),

        dbc.Row([
            # Main Approvals Table
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.Div([
                            html.Span([
                                html.I(className="fas fa-list-check me-2"),
                                "Pending Approvals"
                            ], style={"fontWeight": "600"}),
                            html.Span([
                                resource_link("lakebase:s2p_operations.pending_approvals", "Lakebase", "fa-database"),
                            ], className="ms-3"),
                            dbc.ButtonGroup([
                                dbc.Button([html.I(className="fas fa-check-double me-1"), "Batch Approve"],
                                           id="batch-approve-btn", color="success", size="sm", outline=True,
                                           className="me-2", disabled=True),
                                dbc.Button([html.I(className="fas fa-sync me-1"), "Refresh"],
                                           id="refresh-approvals-btn", color="secondary", size="sm", outline=True)
                            ], className="ms-auto"),
                        ], style={"display": "flex", "alignItems": "center", "width": "100%"})
                    ]),
                    dbc.CardBody([
                        # Filter row
                        dbc.Row([
                            dbc.Col([
                                dbc.Select(
                                    id="approval-filter-priority",
                                    options=[
                                        {"label": "All Priorities", "value": "ALL"},
                                        {"label": "Urgent Only", "value": "Urgent"},
                                        {"label": "Early Pay Eligible", "value": "DISCOUNT"},
                                    ],
                                    value="ALL",
                                    size="sm"
                                )
                            ], width=3),
                            dbc.Col([
                                dbc.Select(
                                    id="approval-filter-amount",
                                    options=[
                                        {"label": "All Amounts", "value": "ALL"},
                                        {"label": "Under $10K", "value": "SMALL"},
                                        {"label": "$10K - $50K", "value": "MEDIUM"},
                                        {"label": "Over $50K", "value": "LARGE"},
                                    ],
                                    value="ALL",
                                    size="sm"
                                )
                            ], width=3),
                        ], className="mb-3"),
                        # Table
                        html.Div(id="approvals-table", style={"maxHeight": "400px", "overflowY": "auto"})
                    ])
                ], className="shadow-sm")
            ], width=8),

            # Right sidebar - Cash Flow & Budget
            dbc.Col([
                # Early Pay Opportunities
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-bolt me-2", style={"color": COLOR_WARNING}),
                        html.Span("Early Pay Opportunities", style={"fontWeight": "600"})
                    ], style={"backgroundColor": "#fff3cd"}),
                    dbc.CardBody([
                        html.Div(id="early-pay-opportunities")
                    ], style={"maxHeight": "180px", "overflowY": "auto"})
                ], className="shadow-sm mb-3"),

                # Cash Flow Timeline
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-calendar-alt me-2", style={"color": COLOR_INFO}),
                        html.Span("Payment Timeline", style={"fontWeight": "600"})
                    ]),
                    dbc.CardBody([
                        html.Div(id="payment-timeline")
                    ])
                ], className="shadow-sm mb-3"),

                # Top Suppliers by Pending
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-building me-2", style={"color": COLOR_DARK}),
                        html.Span("Top Suppliers Pending", style={"fontWeight": "600"})
                    ]),
                    dbc.CardBody([
                        html.Div(id="top-suppliers-pending")
                    ])
                ], className="shadow-sm"),
            ], width=4),
        ]),

        # Approval Detail Modal
        dbc.Modal([
            dbc.ModalHeader(dbc.ModalTitle(id="approval-modal-title")),
            dbc.ModalBody(id="approval-modal-body"),
            dbc.ModalFooter([
                dbc.Button("Cancel", id="approval-modal-cancel", color="secondary", outline=True),
                dbc.Button("Confirm", id="approval-modal-confirm", color="success"),
            ])
        ], id="approval-modal", is_open=False),

        # Toast notification
        dbc.Toast(
            id="approval-toast",
            header="Action Completed",
            is_open=False,
            dismissable=True,
            duration=4000,
            style={"position": "fixed", "top": 20, "right": 20, "width": 350},
        ),

        # Store for selected approval
        dcc.Store(id="selected-approval-store"),
    ])


# ==================== MATCHING PAGE ====================
def create_matching_page():
    """Invoice matching exceptions page with filters and resolution workflow"""
    return html.Div([
        # Store for exception row data (used for detail panel)
        dcc.Store(id="exceptions-data-store", data={}),

        html.H2("Invoice Matching & Exceptions", className="mb-2",
                style={"fontWeight": "600", "color": COLOR_DARK}),
        html.P("3-way match analysis: PO ↔ Goods Receipt ↔ Invoice",
               className="text-muted mb-4"),

        # KPI Summary Cards
        html.Div(id="matching-kpis", className="mb-4"),

        # Filters Row
        dbc.Card([
            dbc.CardBody([
                dbc.Row([
                    dbc.Col([
                        dbc.Label("Exception Type", className="small fw-bold"),
                        dcc.Dropdown(
                            id="match-filter-type",
                            options=[
                                {"label": "All Exceptions", "value": "ALL"},
                                {"label": "Price Variance", "value": "Price Variance"},
                                {"label": "Quantity Variance", "value": "Quantity Variance"},
                                {"label": "Missing GR", "value": "Missing GR"},
                                {"label": "Missing Invoice", "value": "Missing Invoice"},
                            ],
                            value="ALL",
                            clearable=False,
                        )
                    ], md=3),
                    dbc.Col([
                        dbc.Label("Supplier", className="small fw-bold"),
                        dcc.Dropdown(
                            id="match-filter-supplier",
                            placeholder="All Suppliers",
                        )
                    ], md=4),
                    dbc.Col([
                        dbc.Label("Min Variance ($)", className="small fw-bold"),
                        dbc.Input(id="match-filter-variance", type="number", placeholder="0", value=0, size="sm")
                    ], md=2),
                    # Hidden placeholder for removed business unit filter
                    dcc.Store(id="match-filter-bu", data=None),
                ], className="align-items-end"),
            ])
        ], className="shadow-sm mb-3", style={"border": "1px solid #e2e8f0"}),

        # Main Content: Exceptions Table + Details Panel
        dbc.Row([
            # Exceptions Table
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.Span("Exceptions", style={"fontWeight": "600"}),
                        dbc.Badge(id="exception-count-badge", color="danger", className="ms-2"),
                        html.Span([
                            resource_link(f"{CATALOG_NAME}.{GOLD_SCHEMA}.gold_three_way_match", "UC Table", "fa-table"),
                        ], className="ms-auto"),
                    ], style={"display": "flex", "alignItems": "center"}),
                    dbc.CardBody(id="exceptions-table", style={"maxHeight": "250px", "overflowY": "auto"})
                ], className="shadow-sm h-100", style={"border": "1px solid #e2e8f0"})
            ], md=7),

            # Details Panel
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader("Exception Details", style={"fontWeight": "600"}),
                    dbc.CardBody(id="exception-details", children=[
                        html.Div([
                            html.I(className="fas fa-mouse-pointer fa-2x text-muted mb-3"),
                            html.P("Click on an exception to view details", className="text-muted text-center")
                        ], className="text-center py-4")
                    ])
                ], className="shadow-sm h-100", style={"border": "1px solid #e2e8f0"})
            ], md=5),
        ]),

        # Exception Workflow Section
        html.Hr(className="my-4"),
        dbc.Card([
            dbc.CardHeader([
                html.I(className="fas fa-tasks me-2", style={"color": COLOR_DARK}),
                html.Span("Exception Workflow", style={"fontWeight": "600"}),
                html.Small(" — Track escalated items through resolution", className="text-muted ms-2"),
                html.Span([
                    resource_link("lakebase:s2p_operations.match_exceptions", "Lakebase", "fa-database"),
                ], className="ms-auto"),
            ], style={"display": "flex", "alignItems": "center"}),
            dbc.CardBody([
                # Tab navigation buttons
                dbc.ButtonGroup([
                    dbc.Button([html.I(className="fas fa-flag me-1"), "Escalated"],
                               id="tab-escalated-btn", color="warning", outline=True, className="me-1"),
                    dbc.Button([html.I(className="fas fa-check-circle me-1"), "Resolved"],
                               id="tab-resolved-btn", color="success", outline=True),
                ], className="mb-3"),
                # Escalated section
                html.Div([
                    html.H6([html.I(className="fas fa-flag me-2 text-warning"), "Escalated Items"], className="mb-3"),
                    html.Div(id="escalated-table",
                             style={"maxHeight": "300px", "overflowY": "auto"},
                             children=[html.P("Loading...", className="text-muted text-center")])
                ], id="escalated-section"),
                # Resolved section (hidden by default)
                html.Div([
                    html.H6([html.I(className="fas fa-check-circle me-2 text-success"), "Resolved Items"], className="mb-3"),
                    html.Div(id="resolved-exceptions-table",
                             style={"maxHeight": "300px", "overflowY": "auto"},
                             children=[html.P("Loading...", className="text-muted text-center")])
                ], id="resolved-section", style={"display": "none"}),
            ])
        ], className="shadow-sm mb-4", style={"border": f"2px solid {COLOR_DARK}"}),
        # Hidden element for tab switching
        html.Div(id="exception-workflow-tabs", style={"display": "none"}),
        # Hidden elements for backward compatibility
        html.Div([
            dbc.Badge(id="escalated-count-badge", style={"display": "none"}),
            html.Div(id="refresh-escalated-btn", style={"display": "none"}),
            html.Div(id="open-exceptions-table", style={"display": "none"}),
        ]),

        # Resolution Toast
        dbc.Toast(
            id="resolution-toast",
            header="Action Completed",
            is_open=False,
            dismissable=True,
            duration=4000,
            style={"position": "fixed", "top": 20, "right": 20, "width": 350},
        ),

        # Resolution Modal
        dbc.Modal([
            dbc.ModalHeader(dbc.ModalTitle(id="resolution-modal-title")),
            dbc.ModalBody(id="resolution-modal-body"),
            dbc.ModalFooter([
                dbc.Button("Cancel", id="resolution-modal-cancel", color="secondary", className="me-2"),
                dbc.Button("Confirm Resolution", id="resolution-modal-confirm", color="success"),
            ])
        ], id="resolution-modal", size="lg", is_open=False)
    ])


# ==================== AUDIT LOG PAGE ====================
def create_audit_page():
    """Audit log page"""
    return html.Div([
        html.H2("Audit Log", className="mb-4", style={"fontWeight": "600", "color": COLOR_DARK}),

        dbc.Card([
            dbc.CardHeader([
                html.Span("Recent Activity", style={"fontWeight": "600"}),
                html.Span([
                    resource_link("lakebase:s2p_operations.audit_log", "Lakebase Table", "fa-database"),
                ], className="ms-auto"),
            ], style={"display": "flex", "alignItems": "center", "justifyContent": "space-between"}),
            dbc.CardBody(id="audit-log-table")
        ])
    ])


# ==================== COMPLIANCE INTELLIGENCE PAGE ====================
def create_compliance_page():
    """Compliance Intelligence page with document analysis and certification tracking"""
    return html.Div([
        html.H2("Compliance Intelligence", className="mb-2",
                style={"fontWeight": "600", "color": COLOR_DARK}),
        html.P("AI-powered supplier compliance document analysis and certification tracking",
               className="text-muted mb-4"),

        # KPI Summary Cards
        html.Div(id="compliance-kpis", className="mb-4"),

        # Main Content
        dbc.Row([
            # Left: Compliance Status Table
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.Div([
                            html.Span([
                                html.I(className="fas fa-clipboard-list me-2"),
                                "Compliance Status"
                            ], style={"fontWeight": "600"}),
                            html.Span([
                                resource_link(f"{CATALOG_NAME}.{GOLD_SCHEMA}.supplier_compliance_status", "UC Table", "fa-table"),
                            ], className="ms-3"),
                            dbc.ButtonGroup([
                                dbc.Button([html.I(className="fas fa-sync me-1"), "Refresh"],
                                           id="refresh-compliance-btn", color="secondary", size="sm", outline=True)
                            ], className="ms-auto"),
                        ], style={"display": "flex", "alignItems": "center", "width": "100%"})
                    ]),
                    dbc.CardBody([
                        # Filters
                        dbc.Row([
                            dbc.Col([
                                dbc.Select(
                                    id="compliance-filter-status",
                                    options=[
                                        {"label": "All Statuses", "value": "ALL"},
                                        {"label": "Valid", "value": "VALID"},
                                        {"label": "Expiring Soon", "value": "EXPIRING_SOON"},
                                        {"label": "Expired", "value": "EXPIRED"},
                                        {"label": "Missing", "value": "MISSING"},
                                    ],
                                    value="ALL",
                                    size="sm"
                                )
                            ], width=3),
                            dbc.Col([
                                dbc.Select(
                                    id="compliance-filter-type",
                                    options=[
                                        {"label": "All Types", "value": "ALL"},
                                        {"label": "ISO 9001", "value": "ISO_9001"},
                                        {"label": "ISO 14001", "value": "ISO_14001"},
                                        {"label": "Safety/OSHA", "value": "SAFETY"},
                                        {"label": "Audit Report", "value": "AUDIT"},
                                    ],
                                    value="ALL",
                                    size="sm"
                                )
                            ], width=3),
                            dbc.Col([
                                dcc.Dropdown(
                                    id="compliance-filter-supplier",
                                    placeholder="All Suppliers",
                                    className="small"
                                )
                            ], width=6),
                        ], className="mb-3"),
                        # Table
                        html.Div(id="compliance-table", style={"maxHeight": "400px", "overflowY": "auto"})
                    ])
                ], className="shadow-sm h-100")
            ], width=7),

            # Right: Details Panel
            dbc.Col([
                # Document Details
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-file-alt me-2"),
                        html.Span("Document Details", style={"fontWeight": "600"})
                    ]),
                    dbc.CardBody(id="compliance-details", children=[
                        html.Div([
                            html.I(className="fas fa-mouse-pointer fa-2x text-muted mb-3"),
                            html.P("Click on a row to view document details",
                                   className="text-muted text-center")
                        ], className="text-center py-4")
                    ], style={"maxHeight": "320px", "overflowY": "auto"})
                ], className="shadow-sm mb-3"),

                # Expiring Soon Alerts
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-exclamation-triangle me-2", style={"color": COLOR_WARNING}),
                        html.Span("Expiring Soon", style={"fontWeight": "600"}),
                        html.Span([
                            resource_link(f"{CATALOG_NAME}.{GOLD_SCHEMA}.supplier_compliance_status", "", "fa-external-link-alt"),
                        ], className="ms-auto"),
                    ], style={"backgroundColor": "#fff3cd", "display": "flex", "alignItems": "center"}),
                    dbc.CardBody(id="expiring-alerts", style={"maxHeight": "150px", "overflowY": "auto"})
                ], className="shadow-sm"),
            ], width=5),
        ]),

        # Analyze New Document Section - Full Width, Prominent
        html.Hr(className="my-4"),
        dbc.Card([
            dbc.CardHeader([
                html.I(className="fas fa-magic me-2", style={"color": COLOR_ACCENT}),
                html.Span("Analyze New Document", style={"fontWeight": "600", "fontSize": "1.1rem"}),
                html.Small(" — Upload a compliance PDF for AI-powered extraction",
                           className="text-muted ms-2"),
                html.A([
                    html.I(className="fas fa-history me-1"),
                    "View Parse History"
                ], href=f"{WORKSPACE_URL}/explore/data/{CATALOG_NAME}/{GOLD_SCHEMA}/app_query_history",
                   target="_blank",
                   className="ms-auto small text-decoration-none",
                   style={"color": COLOR_ACCENT}),
            ], style={"backgroundColor": "#e0f2fe", "display": "flex", "alignItems": "center"}),
            dbc.CardBody([
                dbc.Row([
                    # Upload area
                    dbc.Col([
                        dcc.Upload(
                            id="compliance-upload",
                            children=html.Div([
                                html.I(className="fas fa-cloud-upload-alt fa-3x mb-2",
                                       style={"color": COLOR_ACCENT}),
                                html.Div("Drop PDF here or click to browse",
                                         className="fw-bold"),
                                html.Small("Supports ISO certificates, audit reports, safety certifications",
                                           className="text-muted")
                            ], className="text-center py-4"),
                            style={
                                "width": "100%",
                                "borderWidth": "2px",
                                "borderStyle": "dashed",
                                "borderRadius": "8px",
                                "borderColor": COLOR_ACCENT,
                                "cursor": "pointer",
                                "backgroundColor": "#f8fafc",
                                "minHeight": "150px"
                            },
                            accept=".pdf"
                        ),
                    ], md=4),
                    # Results area - wider
                    dbc.Col([
                        # Store for extracted data and duplicate detection
                        dcc.Store(id="extracted-data-store"),
                        dcc.Store(id="duplicate-record-store", data=None),
                        # Hidden placeholder for replace button (created dynamically on duplicate)
                        html.Div(dbc.Button(id="replace-record-btn", style={"display": "none"}), style={"display": "none"}),
                        # Loading wrapper for AI processing feedback
                        dcc.Loading(
                            id="upload-loading",
                            type="default",
                            children=[
                                html.Div(id="upload-result", children=[
                                    html.Div([
                                        html.I(className="fas fa-robot fa-2x text-muted mb-2"),
                                        html.P("Upload a compliance document to analyze with AI",
                                               className="text-muted small mb-1"),
                                        html.Small("Extracts: supplier name, cert type, dates, findings",
                                                   className="text-muted")
                                    ], className="text-center py-4")
                                ]),
                            ],
                            style={"minHeight": "150px"},
                            color=COLOR_ACCENT,
                            # Custom loading text below spinner
                            custom_spinner=html.Div([
                                dbc.Spinner(color="primary", size="lg"),
                                html.Div([
                                    html.P("🔍 Reading the fine print...",
                                           className="text-muted small mt-3 mb-1", id="loading-msg-1"),
                                    html.Small("AI is extracting compliance data",
                                               className="text-muted fst-italic"),
                                ], className="text-center")
                            ], className="text-center py-3"),
                        ),
                    ], md=5),
                    # Save confirmation area
                    dbc.Col([
                        html.Div(id="save-result", children=[
                            html.Div([
                                html.I(className="fas fa-database fa-2x text-muted mb-2"),
                                html.P("Extracted data will appear here",
                                       className="text-muted small mb-1"),
                                html.Small("Click 'Save' to add to compliance tracking",
                                           className="text-muted")
                            ], className="text-center py-4")
                        ])
                    ], md=3),
                ], className="align-items-stretch"),
            ])
        ], className="shadow-sm mb-4", style={"border": f"1px solid {COLOR_ACCENT}"}),

        # Compliance Gaps Section - Full Width Below
        dbc.Card([
            dbc.CardHeader([
                html.I(className="fas fa-search me-2", style={"color": COLOR_DANGER}),
                html.Span("Compliance Gaps & Findings", style={"fontWeight": "600"}),
                dbc.Badge(id="gaps-count-badge", color="danger", className="ms-2"),
                html.Span([
                    resource_link(f"{CATALOG_NAME}.{GOLD_SCHEMA}.supplier_compliance_status", "UC Table", "fa-table"),
                ], className="ms-auto"),
            ], style={"display": "flex", "alignItems": "center"}),
            dbc.CardBody([
                html.Div(id="compliance-gaps-table", style={"maxHeight": "200px", "overflowY": "auto"})
            ])
        ], className="shadow-sm"),

        # PDF Preview Modal
        dbc.Modal([
            dbc.ModalHeader(dbc.ModalTitle(id="pdf-modal-title")),
            dbc.ModalBody(id="pdf-modal-body", style={"minHeight": "500px"}),
            dbc.ModalFooter([
                html.A(
                    dbc.Button([html.I(className="fas fa-external-link-alt me-2"), "Open in Unity Catalog"],
                               color="primary", size="sm"),
                    id="pdf-modal-uc-link",
                    href="#",
                    target="_blank"
                ),
                dbc.Button("Close", id="pdf-modal-close", color="secondary", size="sm", className="ms-2"),
            ])
        ], id="pdf-preview-modal", size="lg", is_open=False),

        # Store for selected compliance record
        dcc.Store(id="selected-compliance-store"),
    ])


# ==================== ARCHITECTURE PAGE ====================
def create_architecture_page():
    """Interactive architecture diagram with links to Databricks resources"""

    nodes = [
        # Data Sources (Row 1)
        {"data": {"id": "sources", "label": "Source Systems\n(ERP + SAP)", "type": "source"},
         "position": {"x": 100, "y": 200}},
        # Data Lake (Row 1)
        {"data": {"id": "volumes", "label": "Raw Data\n(Volumes)", "type": "storage"},
         "position": {"x": 260, "y": 200}},
        {"data": {"id": "pipeline", "label": "Lakeflow\nPipeline", "type": "pipeline"},
         "position": {"x": 420, "y": 200}},
        {"data": {"id": "uc", "label": "Unity Catalog", "type": "catalog"},
         "position": {"x": 650, "y": 200}},
        # PDF Documents as child of UC (compound node)
        {"data": {"id": "pdfs", "label": "PDF Docs", "type": "pdfs", "parent": "uc"},
         "position": {"x": 750, "y": 200}},
        # Services (Row 2)
        {"data": {"id": "genie", "label": "Genie\nSpace", "type": "genie"},
         "position": {"x": 200, "y": 380}},
        {"data": {"id": "docai", "label": "Document\nIntelligence", "type": "docai"},
         "position": {"x": 400, "y": 380}},
        {"data": {"id": "model", "label": "Model Serving\n(Risk Scorer)", "type": "model"},
         "position": {"x": 600, "y": 380}},
        {"data": {"id": "lakebase", "label": "Lakebase\n(PostgreSQL)", "type": "database"},
         "position": {"x": 800, "y": 380}},
        # Dashboard (Row 0)
        {"data": {"id": "dashboard", "label": "AI/BI\nDashboard", "type": "dashboard"},
         "position": {"x": 600, "y": 80}},
        # App (Row 3)
        {"data": {"id": "app", "label": "S2P Control\nTower App", "type": "app"},
         "position": {"x": 500, "y": 520}},
    ]

    edges = [
        # Data flow
        {"data": {"source": "sources", "target": "volumes"}},
        {"data": {"source": "volumes", "target": "pipeline"}},
        {"data": {"source": "pipeline", "target": "uc"}},
        # UC to services (PDFs is inside UC as compound node)
        {"data": {"source": "uc", "target": "genie"}},
        {"data": {"source": "uc", "target": "docai"}},
        {"data": {"source": "uc", "target": "model"}},
        {"data": {"source": "uc", "target": "lakebase"}},
        {"data": {"source": "uc", "target": "dashboard"}},
        # Services to app
        {"data": {"source": "genie", "target": "app"}},
        {"data": {"source": "docai", "target": "app"}},
        {"data": {"source": "model", "target": "app"}},
        {"data": {"source": "lakebase", "target": "app"}},
        {"data": {"source": "dashboard", "target": "app"}},
    ]

    stylesheet = [
        {"selector": "node", "style": {
            "label": "data(label)",
            "text-wrap": "wrap",
            "text-valign": "center",
            "text-halign": "center",
            "font-size": "10px",
            "font-family": "Inter, sans-serif",
            "width": "110px",
            "height": "65px",
            "padding": "8px",
            "background-color": "#f8fafc",
            "border-width": "2px",
            "border-color": "#94a3b8",
            "shape": "round-rectangle",
            "text-max-width": "100px",
            "text-overflow-wrap": "anywhere",
        }},
        {"selector": "[type='source']", "style": {"background-color": "#FEF3C7", "border-color": "#92400E"}},
        {"selector": "[type='pdfs']", "style": {
            "background-color": "#FECACA", "border-color": "#DC2626",
            "width": "55px", "height": "35px", "font-size": "7px"
        }},
        {"selector": "[type='storage']", "style": {"background-color": "#DBEAFE", "border-color": "#1E40AF"}},
        {"selector": "[type='pipeline']", "style": {"background-color": "#FCE7F3", "border-color": "#9D174D"}},
        # Compound node (parent) - UC contains PDFs
        {"selector": "$node > node", "style": {
            "padding-top": "25px", "padding-left": "8px", "padding-bottom": "8px", "padding-right": "8px"
        }},
        {"selector": "[type='catalog']", "style": {
            "background-color": "#D1FAE5", "border-color": "#047857",
            "text-valign": "top", "text-margin-y": "-5px", "font-size": "9px"
        }},
        {"selector": "[type='genie']", "style": {"background-color": "#FED7AA", "border-color": "#92400E"}},
        {"selector": "[type='docai']", "style": {"background-color": "#FEE2E2", "border-color": "#B91C1C"}},
        {"selector": "[type='database']", "style": {"background-color": "#E0E7FF", "border-color": "#3730A3"}},
        {"selector": "[type='model']", "style": {"background-color": "#D1FAE5", "border-color": "#047857"}},
        {"selector": "[type='dashboard']", "style": {"background-color": "#E0E7FF", "border-color": "#2D5A87"}},
        {"selector": "[type='app']", "style": {"background-color": "#E0F2FE", "border-color": "#0E7490", "width": "120px", "height": "70px"}},
        {"selector": "edge", "style": {
            "curve-style": "bezier",
            "target-arrow-shape": "triangle",
            "target-arrow-color": "#94a3b8",
            "line-color": "#94a3b8",
            "width": 2,
        }},
    ]

    return html.Div([
        html.H2("System Architecture", className="mb-4", style={"fontWeight": "600", "color": COLOR_DARK}),

        dbc.Card([
            dbc.CardHeader([
                html.Span("Interactive Architecture Diagram", style={"fontWeight": "600"}),
                html.Small(" — scroll to zoom, drag to pan, click nodes for details", className="text-muted ms-2"),
            ]),
            dbc.CardBody([
                cyto.Cytoscape(
                    id="architecture-graph",
                    elements=nodes + edges,
                    layout={"name": "preset"},
                    style={"width": "100%", "height": "500px", "backgroundColor": "#fafbfc"},
                    stylesheet=stylesheet,
                    userZoomingEnabled=True,
                    userPanningEnabled=True,
                    minZoom=0.5,
                    maxZoom=2.0,
                    boxSelectionEnabled=False,
                )
            ])
        ], className="shadow-sm mb-4", style={"border": "1px solid #e2e8f0"}),

        html.Div(id="architecture-node-details", className="mt-3"),
    ])


# ==================== AI ASSISTANT PAGE (Multi-Agent Supervisor) ====================
def create_assistant_page():
    """AI Assistant with Multi-Agent Supervisor orchestrating Analytics and Compliance agents"""

    return html.Div([
        # Header
        dbc.Row([
            dbc.Col([
                html.H2("AI Assistant", className="mb-0",
                        style={"fontWeight": "600", "color": COLOR_DARK}),
                html.P("Ask questions about spend analytics or compliance policies",
                       className="text-muted mb-0"),
            ]),
            dbc.Col([
                html.A(
                    dbc.Button([html.I(className="fas fa-external-link-alt me-2"), "Open in Databricks"],
                               color="secondary", size="sm", outline=True),
                    href=f"{WORKSPACE_URL}/ml/endpoints/{MAS_ENDPOINT}",
                    target="_blank"
                )
            ], width="auto", className="d-flex align-items-center"),
        ], className="mb-3 align-items-center"),

        # Main chat interface - full width, uses available viewport height
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        # Chat history - uses remaining viewport height
                        html.Div(id="assistant-chat-history", style={
                            "height": "calc(100vh - 280px)",
                            "minHeight": "400px",
                            "overflowY": "auto",
                            "padding": "1.5rem",
                            "backgroundColor": "#f8fafc",
                            "borderRadius": "8px",
                            "marginBottom": "1rem"
                        }, children=[
                            # Welcome message with agent info and sample questions
                            html.Div([
                                html.Div([
                                    html.I(className="fas fa-robot me-2", style={"color": COLOR_ACCENT}),
                                    html.Strong("S2P Assistant"),
                                ], className="mb-3"),
                                html.P("I can help with questions about your source-to-pay data. Try asking:",
                                       style={"color": "#475569", "marginBottom": "1.5rem"}),

                                # Sample questions in a responsive grid
                                dbc.Row([
                                    # Analytics column
                                    dbc.Col([
                                        html.Div([
                                            html.Span([
                                                html.I(className="fas fa-chart-bar me-1"),
                                                "Analytics"
                                            ], style={"color": "#92400e", "fontWeight": "600", "fontSize": "0.85rem"}),
                                        ], className="mb-2"),
                                        html.Div([
                                            dbc.Button("What is our total spend by category?",
                                                       id={"type": "sample-question", "index": 0},
                                                       color="light", size="sm", className="me-2 mb-2 text-start",
                                                       style={"fontSize": "0.85rem", "borderRadius": "20px"}),
                                            dbc.Button("Show top 5 suppliers by invoice volume",
                                                       id={"type": "sample-question", "index": 1},
                                                       color="light", size="sm", className="me-2 mb-2 text-start",
                                                       style={"fontSize": "0.85rem", "borderRadius": "20px"}),
                                        ]),
                                    ], md=4, className="mb-3"),

                                    # Compliance column
                                    dbc.Col([
                                        html.Div([
                                            html.Span([
                                                html.I(className="fas fa-book me-1"),
                                                "Compliance"
                                            ], style={"color": "#1e40af", "fontWeight": "600", "fontSize": "0.85rem"}),
                                        ], className="mb-2"),
                                        html.Div([
                                            dbc.Button("What is the approval threshold for purchases over $100k?",
                                                       id={"type": "sample-question", "index": 2},
                                                       color="light", size="sm", className="me-2 mb-2 text-start",
                                                       style={"fontSize": "0.85rem", "borderRadius": "20px"}),
                                            dbc.Button("Summarize our procurement policy",
                                                       id={"type": "sample-question", "index": 3},
                                                       color="light", size="sm", className="me-2 mb-2 text-start",
                                                       style={"fontSize": "0.85rem", "borderRadius": "20px"}),
                                        ]),
                                    ], md=4, className="mb-3"),

                                    # Risk column
                                    dbc.Col([
                                        html.Div([
                                            html.Span([
                                                html.I(className="fas fa-shield-alt me-1"),
                                                "Risk & Performance"
                                            ], style={"color": "#9a3412", "fontWeight": "600", "fontSize": "0.85rem"}),
                                        ], className="mb-2"),
                                        html.Div([
                                            dbc.Button("What is the risk score for Advanced Logistics Ltd?",
                                                       id={"type": "sample-question", "index": 4},
                                                       color="light", size="sm", className="me-2 mb-2 text-start",
                                                       style={"fontSize": "0.85rem", "borderRadius": "20px"}),
                                            dbc.Button("Show risk factors for Advanced Materials Industries",
                                                       id={"type": "sample-question", "index": 5},
                                                       color="light", size="sm", className="me-2 mb-2 text-start",
                                                       style={"fontSize": "0.85rem", "borderRadius": "20px"}),
                                        ]),
                                    ], md=4, className="mb-3"),
                                ]),
                            ], style={
                                "backgroundColor": "white",
                                "padding": "1.5rem",
                                "borderRadius": "8px",
                                "border": "1px solid #e2e8f0"
                            })
                        ]),

                        # Input area
                        dcc.Loading(
                            id="assistant-input-loading",
                            type="circle",
                            color=COLOR_ACCENT,
                            children=[
                                dbc.InputGroup([
                                    dbc.Input(
                                        id="assistant-question-input",
                                        placeholder="Ask about spend, compliance policies, or supplier risk...",
                                        type="text",
                                        style={"borderRadius": "8px 0 0 8px", "padding": "0.75rem"},
                                        n_submit=0
                                    ),
                                    dbc.Button([
                                        html.I(className="fas fa-paper-plane", id="assistant-btn-icon")
                                    ], id="assistant-ask-btn", color="primary",
                                       style={"borderRadius": "0 8px 8px 0", "padding": "0.75rem 1.25rem"})
                                ], size="lg"),
                            ]
                        ),
                    ])
                ], className="shadow-sm"),
            ], lg=10, className="mx-auto"),
        ], className="justify-content-center"),

        # Hidden elements required by callbacks (no longer displayed)
        html.Div([
            html.Div(id="assistant-response-agent", style={"display": "none"}),
            html.Div(id="assistant-response-content", style={"display": "none"}),
            html.Span(id="assistant-agent-badge", style={"display": "none"}),
        ]),

        # Stores for conversation and streaming state
        dcc.Store(id="assistant-conversation-store", data={"conversation_id": None, "messages": [], "last_agent": None}),
        dcc.Store(id="assistant-request-store", data={"request_id": None, "pending": False}),

        # Interval for polling streaming status (disabled by default)
        dcc.Interval(id="assistant-status-interval", interval=500, n_intervals=0, disabled=True),
    ])


# ==================== GENIE ANALYTICS PAGE ====================
def create_genie_page():
    """Embedded Genie Analytics with natural language chat interface"""
    return html.Div([
        # Header
        dbc.Row([
            dbc.Col([
                html.H2("Genie Analytics", className="mb-0",
                        style={"fontWeight": "600", "color": COLOR_DARK}),
                html.P("Ask questions about your S2P data in natural language",
                       className="text-muted mb-0"),
            ]),
            dbc.Col([
                html.A(
                    dbc.Button([html.I(className="fas fa-external-link-alt me-2"), "Open in Databricks"],
                               color="secondary", size="sm", outline=True),
                    href=f"{WORKSPACE_URL}/genie/rooms/{GENIE_SPACE_ID}",
                    target="_blank"
                )
            ], width="auto", className="d-flex align-items-center"),
        ], className="mb-4 align-items-center"),

        dbc.Row([
            # Chat Panel
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-comments me-2", style={"color": "#f59e0b"}),
                        html.Span("Conversation", style={"fontWeight": "600"}),
                        # Loading spinner in header
                        dbc.Spinner(id="genie-spinner", size="sm", color="warning",
                                    spinner_style={"marginLeft": "auto", "display": "none"}),
                    ], style={"backgroundColor": "#fefce8", "display": "flex", "alignItems": "center"}),
                    dbc.CardBody([
                        # Chat history
                        html.Div(id="genie-chat-history", style={
                            "height": "400px",
                            "overflowY": "auto",
                            "padding": "1rem",
                            "backgroundColor": "#f8fafc",
                            "borderRadius": "8px",
                            "marginBottom": "1rem"
                        }, children=[
                            # Welcome message
                            html.Div([
                                html.Div([
                                    html.I(className="fas fa-robot me-2", style={"color": "#f59e0b"}),
                                    html.Strong("Genie"),
                                ], className="mb-2"),
                                html.P([
                                    "Hello! I'm your S2P Analytics Assistant. Ask me questions like:",
                                    html.Ul([
                                        html.Li("What are our top 5 suppliers by spend?"),
                                        html.Li("How many invoices are pending approval?"),
                                        html.Li("What's the average payment cycle time?"),
                                        html.Li("Which suppliers have the highest risk scores?"),
                                    ], style={"marginTop": "0.5rem", "marginBottom": "0"})
                                ], className="mb-0", style={"color": "#475569"}),
                            ], style={
                                "backgroundColor": "white",
                                "padding": "1rem",
                                "borderRadius": "8px",
                                "border": "1px solid #e2e8f0"
                            })
                        ]),
                        # Input area with loading wrapper
                        dcc.Loading(
                            id="genie-input-loading",
                            type="circle",
                            color="#f59e0b",
                            children=[
                                dbc.InputGroup([
                                    dbc.Input(
                                        id="genie-question-input",
                                        placeholder="Ask a question about your S2P data...",
                                        type="text",
                                        style={"borderRadius": "8px 0 0 8px"},
                                        n_submit=0
                                    ),
                                    dbc.Button([
                                        html.I(className="fas fa-paper-plane", id="genie-btn-icon")
                                    ], id="genie-ask-btn", color="warning",
                                       style={"borderRadius": "0 8px 8px 0"})
                                ]),
                            ]
                        ),
                    ])
                ], className="shadow-sm h-100"),
            ], md=6),

            # Results Panel
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader([
                        html.I(className="fas fa-table me-2", style={"color": "#0ea5e9"}),
                        html.Span("Query Results", style={"fontWeight": "600"}),
                        html.Span(id="genie-result-status", className="ms-auto badge bg-secondary",
                                  style={"fontSize": "0.75rem"})
                    ], style={"backgroundColor": "#f0f9ff", "display": "flex", "alignItems": "center"}),
                    dbc.CardBody([
                        # SQL display (collapsible)
                        html.Div(id="genie-sql-display", style={"marginBottom": "1rem"}),
                        # Results table
                        html.Div(id="genie-results-table", style={
                            "maxHeight": "400px",
                            "overflowY": "auto"
                        }),
                    ])
                ], className="shadow-sm h-100"),
            ], md=6),
        ]),

        # Store for conversation state
        dcc.Store(id="genie-conversation-store", data={"conversation_id": None, "messages": []}),
    ])


# ==================== PAGE ROUTING ====================
@callback(
    Output("page-content", "children"),
    Output("current-page-store", "data"),
    Input("url", "pathname")
)
def render_page(pathname):
    """Render page content and track current page to prevent race conditions"""
    page_data = {"pathname": pathname, "timestamp": dash.callback_context.triggered_id}

    if pathname == "/" or pathname == "":
        return create_home_page(), page_data
    elif pathname == "/dashboard":
        return create_dashboard_page(), page_data
    elif pathname == "/risk":
        return create_risk_scoring_page(), page_data
    elif pathname == "/approvals":
        return create_approvals_page(), page_data
    elif pathname == "/matching":
        return create_matching_page(), page_data
    elif pathname == "/compliance":
        return create_compliance_page(), page_data
    elif pathname == "/assistant":
        return create_assistant_page(), page_data
    elif pathname == "/audit":
        return create_audit_page(), page_data
    elif pathname == "/genie":
        return create_genie_page(), page_data
    elif pathname == "/architecture":
        return create_architecture_page(), page_data
    return html.Div([html.H1("404"), html.P(f"Page '{pathname}' not found.")]), page_data


# Home page alerts banner callback
@callback(
    Output("home-alerts-banner", "children"),
    Input("url", "pathname")
)
def update_home_alerts(pathname):
    """Show attention alerts on home page"""
    if pathname != "/" and pathname != "":
        return None

    alerts = []

    try:
        # Check for expired/expiring certifications
        compliance_summary = document_client.get_compliance_summary()
        expired_count = compliance_summary.get('expired_count', 0)
        expiring_count = compliance_summary.get('expiring_count', 0)

        if expired_count > 0:
            alerts.append({
                "icon": "fa-exclamation-circle",
                "color": "#dc2626",
                "bg": "#fef2f2",
                "text": f"{expired_count} supplier certification{'s' if expired_count > 1 else ''} expired",
                "link": "/compliance",
                "link_text": "Review now"
            })

        if expiring_count > 0:
            alerts.append({
                "icon": "fa-clock",
                "color": "#d97706",
                "bg": "#fffbeb",
                "text": f"{expiring_count} certification{'s' if expiring_count > 1 else ''} expiring soon",
                "link": "/compliance",
                "link_text": "View details"
            })

        # Check for pending approvals
        pending = lakebase_client.get_pending_approvals()
        pending_count = len(pending) if pending else 0
        if pending_count > 0:
            total_amount = sum(float(p.get('amount', 0)) for p in pending)
            alerts.append({
                "icon": "fa-file-invoice-dollar",
                "color": "#2563eb",
                "bg": "#eff6ff",
                "text": f"{pending_count} payment{'s' if pending_count > 1 else ''} pending approval (${total_amount:,.0f})",
                "link": "/approvals",
                "link_text": "Approve"
            })

    except Exception:
        pass  # Silently fail if data not available

    if not alerts:
        return None

    return html.Div([
        dbc.Row([
            dbc.Col([
                html.Div([
                    html.I(className=f"fas {alert['icon']} me-2", style={"color": alert['color']}),
                    html.Span(alert['text'], style={"color": "#374151"}),
                    html.A(alert['link_text'], href=alert['link'], className="ms-2",
                           style={"color": alert['color'], "fontWeight": "500", "textDecoration": "none"}),
                ], style={
                    "backgroundColor": alert['bg'],
                    "padding": "0.75rem 1rem",
                    "borderRadius": "8px",
                    "borderLeft": f"4px solid {alert['color']}",
                })
            ], md=12 if len(alerts) == 1 else (12 // len(alerts)), className="mb-2")
            for alert in alerts[:3]  # Max 3 alerts
        ]),
    ])


# Navigation highlight callback
@callback(
    Output({"type": "nav-link", "href": ALL}, "style"),
    Input("url", "pathname")
)
def update_nav_highlight(pathname):
    """Highlight the active navigation link"""
    # Normalize pathname
    if pathname == "" or pathname is None:
        pathname = "/"

    styles = []
    for item in NAV_ITEMS:
        href = item["href"]
        is_active = (pathname == href) or (pathname == "" and href == "/")

        if is_active:
            styles.append({
                "textDecoration": "none",
                "borderRadius": "0.375rem",
                "backgroundColor": "rgba(255, 255, 255, 0.2)",
                "fontWeight": "600"
            })
        else:
            styles.append({
                "textDecoration": "none",
                "borderRadius": "0.375rem"
            })

    return styles


# ==================== CALLBACKS ====================
# Lakebase Project ID for links
LAKEBASE_PROJECT = "s2p-operations-db"


@callback(
    Output("approvals-table", "children"),
    Output("kpi-pending-count", "children"),
    Output("kpi-pending-amount", "children"),
    Output("kpi-urgent-count", "children"),
    Output("kpi-urgent-amount", "children"),
    Output("kpi-discount-savings", "children"),
    Output("kpi-discount-count", "children"),
    Output("kpi-budget-pct", "children"),
    Output("kpi-budget-remaining", "children"),
    Output("early-pay-opportunities", "children"),
    Output("payment-timeline", "children"),
    Output("top-suppliers-pending", "children"),
    Input("refresh-approvals-btn", "n_clicks"),
    Input("url", "pathname"),
    Input("approval-filter-priority", "value"),
    Input("approval-filter-amount", "value"),
)
def update_approvals_page(n_clicks, pathname, filter_priority, filter_amount):
    """Load and display payment approvals with early pay optimization and budget context"""
    if pathname != "/approvals":
        raise PreventUpdate

    from datetime import datetime, timedelta
    import random

    # Default empty returns
    empty_return = (
        dbc.Alert("No pending approvals found.", color="info"),
        "0", "$0", "0", "$0", "$0", "0 eligible", "0%", "$0 remaining",
        html.P("No early pay opportunities", className="text-muted small"),
        html.P("No payments scheduled", className="text-muted small"),
        html.P("No data", className="text-muted small"),
    )

    try:
        approvals = lakebase_client.get_pending_approvals()
        if not approvals:
            return empty_return
    except Exception as e:
        error_alert = dbc.Alert([html.Strong("Lakebase Error: "), str(e)], color="danger")
        return (error_alert,) + empty_return[1:]

    # Enrich approvals with early pay discount data and supplier context
    # In production, this would come from actual payment terms in the system
    today = datetime.now().date()
    enriched = []
    for approval in approvals:
        amount = float(approval.get('amount', 0))
        created = approval.get('created_at')

        # Simulate payment terms (2/10 Net 30, 1/15 Net 45, or Net 30)
        # Based on amount tiers - larger invoices often have better terms
        if amount > 50000:
            discount_pct, discount_days, net_days = 2.0, 10, 30
        elif amount > 20000:
            discount_pct, discount_days, net_days = 1.5, 15, 45
        elif amount > 5000:
            discount_pct, discount_days, net_days = 1.0, 10, 30
        else:
            discount_pct, discount_days, net_days = 0, 0, 30

        # Calculate dates
        if isinstance(created, str):
            try:
                invoice_date = datetime.strptime(created[:10], '%Y-%m-%d').date()
            except:
                invoice_date = today - timedelta(days=random.randint(5, 25))
        else:
            invoice_date = created.date() if hasattr(created, 'date') else today - timedelta(days=10)

        discount_deadline = invoice_date + timedelta(days=discount_days) if discount_days > 0 else None
        due_date = invoice_date + timedelta(days=net_days)
        days_until_due = (due_date - today).days
        days_until_discount = (discount_deadline - today).days if discount_deadline else None

        # Calculate discount savings
        discount_savings = amount * (discount_pct / 100) if discount_pct > 0 and days_until_discount and days_until_discount > 0 else 0

        # Simulate YTD spend for supplier (would come from UC in production)
        supplier_name = approval.get('supplier_name', 'Unknown')
        ytd_spend = hash(supplier_name) % 3000000 + 500000  # Consistent per supplier

        enriched.append({
            **approval,
            'discount_pct': discount_pct,
            'discount_days': discount_days,
            'net_days': net_days,
            'discount_deadline': discount_deadline,
            'due_date': due_date,
            'days_until_due': days_until_due,
            'days_until_discount': days_until_discount,
            'discount_savings': discount_savings,
            'ytd_spend': ytd_spend,
            'invoice_date': invoice_date,
        })

    # Apply filters
    filtered = enriched
    if filter_priority == "Urgent":
        filtered = [a for a in filtered if a.get('priority') == 'Urgent' or a['days_until_due'] < 7]
    elif filter_priority == "DISCOUNT":
        filtered = [a for a in filtered if a['discount_savings'] > 0]

    if filter_amount == "SMALL":
        filtered = [a for a in filtered if float(a.get('amount', 0)) < 10000]
    elif filter_amount == "MEDIUM":
        filtered = [a for a in filtered if 10000 <= float(a.get('amount', 0)) < 50000]
    elif filter_amount == "LARGE":
        filtered = [a for a in filtered if float(a.get('amount', 0)) >= 50000]

    # Calculate KPIs
    total_pending = sum(float(a.get('amount', 0)) for a in enriched)
    urgent_items = [a for a in enriched if a.get('priority') == 'Urgent' or a['days_until_due'] < 7]
    urgent_amount = sum(float(a.get('amount', 0)) for a in urgent_items)
    discount_eligible = [a for a in enriched if a['discount_savings'] > 0]
    total_savings = sum(a['discount_savings'] for a in discount_eligible)

    # Budget simulation (would come from actual budget system)
    quarterly_budget = 15000000
    ytd_spent = 11250000
    budget_remaining = quarterly_budget - ytd_spent
    budget_pct = (ytd_spent / quarterly_budget) * 100

    # Build the main table
    rows = []
    for approval in filtered:
        amount = float(approval.get('amount', 0))
        priority = approval.get('priority', 'Normal')
        discount_savings = approval['discount_savings']
        days_until_due = approval['days_until_due']
        days_until_discount = approval['days_until_discount']

        # Priority badge
        if days_until_due < 0:
            priority_badge = dbc.Badge("PAST DUE", color="danger")
        elif days_until_due < 7:
            priority_badge = dbc.Badge(f"Due in {days_until_due}d", color="warning")
        elif priority == 'Urgent':
            priority_badge = dbc.Badge("Urgent", color="danger")
        elif priority == 'High':
            priority_badge = dbc.Badge("High", color="warning")
        else:
            priority_badge = dbc.Badge("Normal", color="secondary")

        # Early pay indicator
        if discount_savings > 0 and days_until_discount and days_until_discount > 0:
            discount_badge = html.Span([
                dbc.Badge(f"Save ${discount_savings:,.0f}", color="success", className="me-1"),
                html.Small(f"{days_until_discount}d left", className="text-muted")
            ])
        elif discount_savings > 0:
            discount_badge = html.Small("Discount expired", className="text-muted")
        else:
            discount_badge = html.Small("—", className="text-muted")

        # YTD spend context
        ytd_spend = approval['ytd_spend']
        spend_context = html.Small(f"YTD: ${ytd_spend/1000000:.1f}M", className="text-muted d-block")

        rows.append(html.Tr([
            html.Td([
                html.Div(approval.get('invoice_id', '')[:12], className="fw-bold"),
                html.Small(str(approval['invoice_date']), className="text-muted"),
            ]),
            html.Td([
                html.Div(approval.get('supplier_name', '')[:18]),
                spend_context,
            ]),
            html.Td([
                html.Div(f"${amount:,.0f}", className="fw-bold"),
                html.Small(f"Due: {approval['due_date']}", className="text-muted d-block"),
            ]),
            html.Td(priority_badge),
            html.Td(discount_badge),
            html.Td([
                dbc.Button([html.I(className="fas fa-check")],
                           id={"type": "approve-btn", "index": approval.get('approval_id')},
                           color="success", size="sm", className="me-1", title="Approve"),
                dbc.Button([html.I(className="fas fa-times")],
                           id={"type": "reject-btn", "index": approval.get('approval_id')},
                           color="outline-danger", size="sm", title="Reject"),
            ], className="text-end")
        ]))

    main_table = dbc.Table([
        html.Thead(html.Tr([
            html.Th("Invoice", className="small"),
            html.Th("Supplier", className="small"),
            html.Th("Amount", className="small"),
            html.Th("Status", className="small"),
            html.Th("Early Pay", className="small"),
            html.Th("", className="small"),
        ]), style={"backgroundColor": "#f8f9fa"}),
        html.Tbody(rows)
    ], striped=True, hover=True, size="sm", className="mb-0")

    # Early Pay Opportunities panel
    early_pay_items = sorted([a for a in enriched if a['discount_savings'] > 0 and a.get('days_until_discount', 0) > 0],
                              key=lambda x: x['discount_savings'], reverse=True)[:5]
    if early_pay_items:
        early_pay_content = html.Div([
            html.Div([
                html.Div([
                    html.Span(f"${a['discount_savings']:,.0f}", className="fw-bold", style={"color": COLOR_SUCCESS}),
                    html.Small(f" ({a['discount_pct']}%)", className="text-muted"),
                ], className="d-flex justify-content-between"),
                html.Div([
                    html.Small(a.get('supplier_name', '')[:20], className="text-muted"),
                    html.Small(f" • {a['days_until_discount']}d left", style={"color": COLOR_WARNING}),
                ]),
            ], className="mb-2 pb-2 border-bottom") for a in early_pay_items
        ])
    else:
        early_pay_content = html.P("No active early pay discounts", className="text-muted small mb-0")

    # Payment Timeline panel
    timeline_buckets = {
        "Past Due": len([a for a in enriched if a['days_until_due'] < 0]),
        "This Week": len([a for a in enriched if 0 <= a['days_until_due'] < 7]),
        "Next Week": len([a for a in enriched if 7 <= a['days_until_due'] < 14]),
        "Later": len([a for a in enriched if a['days_until_due'] >= 14]),
    }
    timeline_amounts = {
        "Past Due": sum(float(a.get('amount', 0)) for a in enriched if a['days_until_due'] < 0),
        "This Week": sum(float(a.get('amount', 0)) for a in enriched if 0 <= a['days_until_due'] < 7),
        "Next Week": sum(float(a.get('amount', 0)) for a in enriched if 7 <= a['days_until_due'] < 14),
        "Later": sum(float(a.get('amount', 0)) for a in enriched if a['days_until_due'] >= 14),
    }
    timeline_colors = {"Past Due": COLOR_DANGER, "This Week": COLOR_WARNING, "Next Week": COLOR_INFO, "Later": COLOR_SUCCESS}

    timeline_content = html.Div([
        html.Div([
            html.Div([
                html.Span(label, className="small"),
                html.Span(f"{count}", className="fw-bold float-end"),
            ]),
            html.Div([
                html.Small(f"${timeline_amounts[label]/1000:.0f}K", style={"color": timeline_colors[label]}),
            ]),
            dbc.Progress(value=count, max=max(timeline_buckets.values()) or 1,
                        color={"Past Due": "danger", "This Week": "warning", "Next Week": "info", "Later": "success"}[label],
                        className="mb-2", style={"height": "4px"}),
        ]) for label, count in timeline_buckets.items() if count > 0
    ])

    # Top Suppliers panel
    supplier_totals = {}
    for a in enriched:
        supplier = a.get('supplier_name', 'Unknown')
        supplier_totals[supplier] = supplier_totals.get(supplier, 0) + float(a.get('amount', 0))
    top_suppliers = sorted(supplier_totals.items(), key=lambda x: x[1], reverse=True)[:5]

    suppliers_content = html.Div([
        html.Div([
            html.Div([
                html.Small(name[:20], className="text-truncate", style={"maxWidth": "120px"}),
                html.Small(f"${amount/1000:.0f}K", className="fw-bold float-end"),
            ], className="d-flex justify-content-between"),
        ], className="mb-2") for name, amount in top_suppliers
    ]) if top_suppliers else html.P("No data", className="text-muted small")

    return (
        main_table,
        str(len(enriched)),
        f"${total_pending/1000:,.0f}K total",
        str(len(urgent_items)),
        f"${urgent_amount/1000:,.0f}K",
        f"${total_savings:,.0f}",
        f"{len(discount_eligible)} eligible",
        f"{budget_pct:.0f}%",
        f"${budget_remaining/1000000:.1f}M remaining",
        early_pay_content,
        timeline_content,
        suppliers_content,
    )


@callback(
    Output("approval-toast", "is_open"),
    Output("approval-toast", "children"),
    Output("refresh-approvals-btn", "n_clicks"),
    Input({"type": "approve-btn", "index": ALL}, "n_clicks"),
    Input({"type": "reject-btn", "index": ALL}, "n_clicks"),
    State("refresh-approvals-btn", "n_clicks"),
    prevent_initial_call=True
)
def handle_approval_action(approve_clicks, reject_clicks, current_refresh_clicks):
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate

    # Check if any button was actually clicked (not just page load)
    all_clicks = (approve_clicks or []) + (reject_clicks or [])
    if not any(c for c in all_clicks if c):
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id']
    if triggered_id == '.' or '.n_clicks' not in triggered_id:
        raise PreventUpdate

    # Increment refresh clicks to trigger page refresh
    new_refresh_clicks = (current_refresh_clicks or 0) + 1

    try:
        id_dict = json.loads(triggered_id.replace('.n_clicks', ''))
        approval_id = id_dict.get('index')
        action_type = id_dict.get('type')

        if not approval_id or not action_type:
            raise PreventUpdate

        if action_type == "approve-btn":
            lakebase_client.approve_payment(approval_id, "app_user")
            return True, [html.I(className="fas fa-check-circle me-2 text-success"), "Payment approved successfully!"], new_refresh_clicks
        elif action_type == "reject-btn":
            lakebase_client.reject_payment(approval_id, "app_user", "Rejected via app")
            return True, [html.I(className="fas fa-times-circle me-2 text-danger"), "Payment rejected."], new_refresh_clicks
    except (json.JSONDecodeError, KeyError):
        raise PreventUpdate
    except Exception as e:
        return True, f"Error: {str(e)}", dash.no_update

    raise PreventUpdate


# ==================== INVOICE MATCHING CALLBACKS ====================
@callback(
    Output("matching-kpis", "children"),
    Output("match-filter-supplier", "options"),
    Input("url", "pathname")
)
def load_matching_page_data(pathname):
    """Load KPIs and filter options when page loads"""
    if pathname != "/matching":
        raise PreventUpdate

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        # Query KPIs
        kpi_query = f"""
        SELECT
            three_way_status,
            COUNT(*) as count,
            ROUND(SUM(ABS(price_variance)), 2) as total_variance
        FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_three_way_match
        WHERE three_way_status != 'Full Match'
        GROUP BY three_way_status
        """
        kpi_result = w.statement_execution.execute_statement(
            warehouse_id=Config.WAREHOUSE_ID, statement=kpi_query, wait_timeout="30s"
        )

        # Query suppliers
        supplier_query = f"""
        SELECT DISTINCT supplier_name FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_three_way_match
        WHERE three_way_status != 'Full Match' ORDER BY supplier_name
        """
        supplier_result = w.statement_execution.execute_statement(
            warehouse_id=Config.WAREHOUSE_ID, statement=supplier_query, wait_timeout="30s"
        )

        # Build KPI cards
        kpi_data = {}
        if kpi_result.result and kpi_result.result.data_array:
            for row in kpi_result.result.data_array:
                kpi_data[row[0]] = {"count": int(row[1]), "variance": float(row[2] or 0)}

        kpi_cards = dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(kpi_data.get("Price Variance", {}).get("count", 0), className="mb-0", style={"color": COLOR_DANGER}),
                        html.Small("Price Variances", className="text-muted", id="tooltip-price-var", style={"cursor": "help"}),
                        html.Div(f"${kpi_data.get('Price Variance', {}).get('variance', 0):,.0f}", className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_DANGER}"}),
                dbc.Tooltip(
                    "Invoice price differs from PO price. Common causes: price changes, incorrect invoicing, or contract terms not applied. Requires review before payment.",
                    target="tooltip-price-var", placement="bottom"
                ),
            ], md=3),
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(kpi_data.get("Quantity Variance", {}).get("count", 0), className="mb-0", style={"color": COLOR_WARNING}),
                        html.Small("Qty Variances", className="text-muted", id="tooltip-qty-var", style={"cursor": "help"}),
                        html.Div(f"${kpi_data.get('Quantity Variance', {}).get('variance', 0):,.0f}", className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_WARNING}"}),
                dbc.Tooltip(
                    "Invoiced quantity differs from what was ordered (PO) or received (GR). May indicate partial shipments, over/under delivery, or data entry errors.",
                    target="tooltip-qty-var", placement="bottom"
                ),
            ], md=3),
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(kpi_data.get("Missing GR", {}).get("count", 0), className="mb-0", style={"color": COLOR_INFO}),
                        html.Small("Missing GR", className="text-muted", id="tooltip-missing-gr", style={"cursor": "help"}),
                        html.Div("Awaiting receipt", className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_INFO}"}),
                dbc.Tooltip(
                    "Goods Receipt (GR) not recorded for this PO/Invoice. The warehouse or receiving team needs to confirm physical receipt of goods before payment can proceed.",
                    target="tooltip-missing-gr", placement="bottom"
                ),
            ], md=3),
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(kpi_data.get("Missing Invoice", {}).get("count", 0), className="mb-0", style={"color": COLOR_MEDIUM}),
                        html.Small("Missing Invoice", className="text-muted", id="tooltip-missing-inv", style={"cursor": "help"}),
                        html.Div("Awaiting invoice", className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_MEDIUM}"}),
                dbc.Tooltip(
                    "Goods received but no invoice from supplier yet. May need to follow up with vendor or check if invoice was sent to wrong address/contact.",
                    target="tooltip-missing-inv", placement="bottom"
                ),
            ], md=3),
        ])

        # Build supplier options
        supplier_options = []
        if supplier_result.result and supplier_result.result.data_array:
            supplier_options = [{"label": row[0], "value": row[0]} for row in supplier_result.result.data_array]

        return kpi_cards, supplier_options

    except Exception as e:
        error_card = dbc.Alert(f"Error loading data: {str(e)}", color="danger")
        return error_card, []


@callback(
    Output("exceptions-table", "children"),
    Output("exception-count-badge", "children"),
    Output("exceptions-data-store", "data"),
    Input("url", "pathname"),
    Input("match-filter-type", "value"),
    Input("match-filter-supplier", "value"),
    Input("match-filter-variance", "value"),
)
def update_exceptions_table(pathname, filter_type, filter_supplier, min_variance):
    """Load filtered exceptions from Unity Catalog with sortable DataTable"""
    if pathname != "/matching":
        raise PreventUpdate

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        # Get PO IDs already in Lakebase workflow (to exclude from main list)
        try:
            lakebase_exceptions = lakebase_client.execute_query(
                "SELECT po_id FROM s2p_operations.match_exceptions WHERE status IN ('ESCALATED', 'RESOLVED', 'WRITTEN_OFF')"
            )
            excluded_pos = {exc['po_id'] for exc in lakebase_exceptions} if lakebase_exceptions else set()
        except Exception:
            excluded_pos = set()

        # Build query with filters (removed business_unit filter)
        where_clauses = ["three_way_status != 'Full Match'"]
        if filter_type and filter_type != "ALL":
            where_clauses.append(f"three_way_status = '{filter_type}'")
        if filter_supplier:
            where_clauses.append(f"supplier_name = '{filter_supplier}'")
        if min_variance and min_variance > 0:
            where_clauses.append(f"ABS(price_variance) >= {min_variance}")

        query = f"""
        SELECT
            po_id, invoice_id, supplier_name, three_way_status, match_status,
            po_amount, invoice_amount, price_variance,
            po_date, receipt_date, invoice_date, fulfillment_rate
        FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_three_way_match
        WHERE {' AND '.join(where_clauses)}
        ORDER BY ABS(price_variance) DESC
        LIMIT 150
        """

        result = w.statement_execution.execute_statement(
            warehouse_id=Config.WAREHOUSE_ID, statement=query, wait_timeout="30s"
        )

        if not result.result or not result.result.data_array:
            return dbc.Alert("No exceptions found matching filters.", color="info"), "0", []

        columns = [col.name for col in result.manifest.schema.columns]
        table_data = []
        full_data = {}  # Store full row data for detail view

        for row_data in result.result.data_array:
            row = dict(zip(columns, row_data))
            po_id = row.get('po_id', '')

            # Skip if already in Lakebase workflow
            if po_id in excluded_pos:
                continue

            variance = float(row.get('price_variance') or 0)

            # Store full data for detail panel
            full_data[po_id] = row

            # Add formatted row for DataTable
            table_data.append({
                "po_id": po_id,
                "invoice_id": row.get('invoice_id', '') or "—",
                "supplier_name": row.get('supplier_name', ''),
                "type": row.get('three_way_status', ''),
                "variance": abs(variance),
                "variance_display": f"${abs(variance):,.0f}" if variance else "—",
            })

            if len(table_data) >= 100:
                break

        # Create sortable DataTable
        data_table = dash_table.DataTable(
            id="exceptions-datatable",
            columns=[
                {"name": "PO ID", "id": "po_id", "type": "text"},
                {"name": "Invoice", "id": "invoice_id", "type": "text"},
                {"name": "Supplier", "id": "supplier_name", "type": "text"},
                {"name": "Type", "id": "type", "type": "text"},
                {"name": "Variance", "id": "variance", "type": "numeric", "format": {"specifier": "$,.0f"}},
            ],
            data=table_data,
            sort_action="native",
            sort_mode="single",
            row_selectable="single",
            selected_rows=[],
            page_size=15,
            style_table={"overflowX": "auto"},
            style_cell={
                "fontSize": "12px",
                "padding": "8px",
                "textAlign": "left",
                "whiteSpace": "nowrap",
                "overflow": "hidden",
                "textOverflow": "ellipsis",
                "maxWidth": "150px",
            },
            style_header={
                "backgroundColor": COLOR_LIGHT,
                "fontWeight": "600",
                "fontSize": "11px",
                "textTransform": "uppercase",
            },
            style_data_conditional=[
                {
                    "if": {"filter_query": "{type} = 'Price Variance'"},
                    "backgroundColor": "#fee2e2",
                },
                {
                    "if": {"filter_query": "{type} = 'Quantity Variance'"},
                    "backgroundColor": "#fef3c7",
                },
                {
                    "if": {"filter_query": "{type} = 'Missing GR'"},
                    "backgroundColor": "#dbeafe",
                },
                {
                    "if": {"filter_query": "{type} = 'Missing Invoice'"},
                    "backgroundColor": "#e0e7ff",
                },
                {
                    "if": {"filter_query": "{variance} > 5000"},
                    "fontWeight": "bold",
                },
                {
                    "if": {"state": "selected"},
                    "backgroundColor": "#c7d2fe",
                    "border": "1px solid #6366f1",
                },
            ],
        )

        return data_table, str(len(table_data)), full_data

    except Exception as e:
        return dbc.Alert(f"Error: {str(e)}", color="danger"), "!", {}


def refresh_main_exceptions_table():
    """Refresh main exceptions list as DataTable, excluding items already in Lakebase workflow"""
    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        # Get PO IDs that are already in Lakebase (escalated, resolved, or written off)
        try:
            lakebase_exceptions = lakebase_client.execute_query(
                "SELECT po_id FROM s2p_operations.match_exceptions WHERE status IN ('ESCALATED', 'RESOLVED', 'WRITTEN_OFF')"
            )
            excluded_pos = {exc['po_id'] for exc in lakebase_exceptions} if lakebase_exceptions else set()
        except Exception:
            excluded_pos = set()

        # Query Unity Catalog, filtering out items in Lakebase (removed business_unit)
        query = f"""
        SELECT
            po_id, invoice_id, supplier_name, three_way_status, match_status,
            po_amount, invoice_amount, price_variance,
            po_date, receipt_date, invoice_date, fulfillment_rate
        FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_three_way_match
        WHERE three_way_status != 'Full Match'
        ORDER BY ABS(price_variance) DESC
        LIMIT 150
        """

        result = w.statement_execution.execute_statement(
            warehouse_id=Config.WAREHOUSE_ID, statement=query, wait_timeout="30s"
        )

        if not result.result or not result.result.data_array:
            return dbc.Alert("No exceptions found.", color="info"), "0"

        columns = [col.name for col in result.manifest.schema.columns]
        table_data = []

        for row_data in result.result.data_array:
            row = dict(zip(columns, row_data))
            po_id = row.get('po_id', '')

            # Skip if already in Lakebase
            if po_id in excluded_pos:
                continue

            variance = float(row.get('price_variance') or 0)

            table_data.append({
                "po_id": po_id,
                "invoice_id": row.get('invoice_id', '') or "—",
                "supplier_name": row.get('supplier_name', ''),
                "type": row.get('three_way_status', ''),
                "variance": abs(variance),
            })

            if len(table_data) >= 100:
                break

        # Return sortable DataTable
        data_table = dash_table.DataTable(
            id="exceptions-datatable",
            columns=[
                {"name": "PO ID", "id": "po_id", "type": "text"},
                {"name": "Invoice", "id": "invoice_id", "type": "text"},
                {"name": "Supplier", "id": "supplier_name", "type": "text"},
                {"name": "Type", "id": "type", "type": "text"},
                {"name": "Variance", "id": "variance", "type": "numeric", "format": {"specifier": "$,.0f"}},
            ],
            data=table_data,
            sort_action="native",
            sort_mode="single",
            row_selectable="single",
            selected_rows=[],
            page_size=15,
            style_table={"overflowX": "auto"},
            style_cell={
                "fontSize": "12px",
                "padding": "8px",
                "textAlign": "left",
                "whiteSpace": "nowrap",
                "overflow": "hidden",
                "textOverflow": "ellipsis",
                "maxWidth": "150px",
            },
            style_header={
                "backgroundColor": COLOR_LIGHT,
                "fontWeight": "600",
                "fontSize": "11px",
                "textTransform": "uppercase",
            },
            style_data_conditional=[
                {"if": {"filter_query": "{type} = 'Price Variance'"}, "backgroundColor": "#fee2e2"},
                {"if": {"filter_query": "{type} = 'Quantity Variance'"}, "backgroundColor": "#fef3c7"},
                {"if": {"filter_query": "{type} = 'Missing GR'"}, "backgroundColor": "#dbeafe"},
                {"if": {"filter_query": "{type} = 'Missing Invoice'"}, "backgroundColor": "#e0e7ff"},
                {"if": {"filter_query": "{variance} > 5000"}, "fontWeight": "bold"},
                {"if": {"state": "selected"}, "backgroundColor": "#c7d2fe", "border": "1px solid #6366f1"},
            ],
        )

        return data_table, str(len(table_data))

    except Exception as e:
        return dbc.Alert(f"Error: {str(e)}", color="danger"), "!"


@callback(
    Output("exception-details", "children"),
    Input("exceptions-datatable", "selected_rows"),
    State("exceptions-datatable", "data"),
    State("exceptions-data-store", "data"),
    prevent_initial_call=True
)
def show_exception_details(selected_rows, table_data, full_data):
    """Show details when a DataTable row is selected"""
    if not selected_rows or len(selected_rows) == 0:
        raise PreventUpdate

    try:
        # Get the selected row data
        selected_idx = selected_rows[0]
        if selected_idx >= len(table_data):
            raise PreventUpdate

        po_id = table_data[selected_idx].get("po_id")
        if not po_id:
            raise PreventUpdate

        # Try to get full data from store first
        row = full_data.get(po_id) if full_data else None

        # If not in store, query from Unity Catalog
        if not row:
            from databricks.sdk import WorkspaceClient
            w = WorkspaceClient()

            query = f"""
            SELECT * FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_three_way_match
            WHERE po_id = '{po_id}'
            """
            result = w.statement_execution.execute_statement(
                warehouse_id=Config.WAREHOUSE_ID, statement=query, wait_timeout="30s"
            )

            if not result.result or not result.result.data_array:
                return html.P("Details not found", className="text-muted")

            columns = [col.name for col in result.manifest.schema.columns]
            row = dict(zip(columns, result.result.data_array[0]))

        variance = float(row.get('price_variance') or 0)
        status = row.get('three_way_status', '')
        tier_colors = {"Price Variance": COLOR_DANGER, "Quantity Variance": COLOR_WARNING,
                       "Missing GR": COLOR_INFO, "Missing Invoice": COLOR_MEDIUM}

        return html.Div([
            # Header
            html.Div([
                dbc.Badge(status, style={"backgroundColor": tier_colors.get(status, "#6b7280")}, className="mb-2"),
                html.H5(row.get('supplier_name', ''), className="mb-1"),
                html.Small(f"PO: {po_id}", className="text-muted"),
            ], className="mb-3"),

            # 3-Way Match Visual
            dbc.Row([
                dbc.Col([
                    html.Div([
                        html.I(className="fas fa-file-alt fa-lg mb-1", style={"color": COLOR_INFO}),
                        html.Div("PO", className="small fw-bold"),
                        html.Div(f"${float(row.get('po_amount') or 0):,.0f}", className="small"),
                        html.Div(str(row.get('po_date', ''))[:10], className="small text-muted"),
                    ], className="text-center")
                ], width=4),
                dbc.Col([
                    html.Div([
                        html.I(className="fas fa-truck fa-lg mb-1", style={"color": COLOR_SUCCESS}),
                        html.Div("GR", className="small fw-bold"),
                        html.Div(f"{row.get('fulfillment_rate', 0)}%" if row.get('receipt_date') else "—", className="small"),
                        html.Div(str(row.get('receipt_date', ''))[:10] if row.get('receipt_date') else "Missing",
                                 className=f"small {'text-muted' if row.get('receipt_date') else 'text-danger'}"),
                    ], className="text-center")
                ], width=4),
                dbc.Col([
                    html.Div([
                        html.I(className="fas fa-file-invoice-dollar fa-lg mb-1", style={"color": COLOR_WARNING}),
                        html.Div("Invoice", className="small fw-bold"),
                        html.Div(f"${float(row.get('invoice_amount') or 0):,.0f}" if row.get('invoice_id') else "—", className="small"),
                        html.Div(str(row.get('invoice_date', ''))[:10] if row.get('invoice_date') else "Missing",
                                 className=f"small {'text-muted' if row.get('invoice_date') else 'text-danger'}"),
                    ], className="text-center")
                ], width=4),
            ], className="mb-3 py-2", style={"backgroundColor": "#f8fafc", "borderRadius": "8px"}),

            # Variance
            html.Div([
                html.Small("Variance:", className="text-muted"),
                html.Span(f" ${abs(variance):,.2f}", className=f"fw-bold {'text-danger' if variance != 0 else 'text-success'}"),
                html.Span(f" ({'+' if variance > 0 else ''}{variance/float(row.get('po_amount') or 1)*100:.1f}%)" if row.get('po_amount') else "",
                         className="small text-muted"),
            ], className="mb-3"),

            # Resolution Actions - pass full exception data for proper storage
            html.Hr(),
            html.Div([
                dbc.Button([html.I(className="fas fa-check me-1"), "Resolve"],
                           id={"type": "resolve-btn", "index": json.dumps({
                               "po_id": po_id,
                               "invoice_id": row.get('invoice_id', ''),
                               "exception_type": status,
                               "variance_amount": variance
                           })},
                           color="success", size="sm", className="me-2"),
                dbc.Button([html.I(className="fas fa-flag me-1"), "Escalate"],
                           id={"type": "escalate-btn", "index": json.dumps({
                               "po_id": po_id,
                               "invoice_id": row.get('invoice_id', ''),
                               "exception_type": status,
                               "variance_amount": variance
                           })},
                           color="warning", size="sm", className="me-2"),
                dbc.Button([html.I(className="fas fa-times me-1"), "Write Off"],
                           id={"type": "writeoff-btn", "index": json.dumps({
                               "po_id": po_id,
                               "invoice_id": row.get('invoice_id', ''),
                               "exception_type": status,
                               "variance_amount": variance
                           })},
                           color="secondary", size="sm"),
            ]),
        ])

    except Exception as e:
        return dbc.Alert(f"Error loading details: {str(e)}", color="danger")


@callback(
    Output("resolution-toast", "is_open"),
    Output("resolution-toast", "children"),
    Output("escalated-table", "children", allow_duplicate=True),
    Output("resolved-exceptions-table", "children", allow_duplicate=True),
    Output("escalated-section", "style", allow_duplicate=True),
    Output("resolved-section", "style", allow_duplicate=True),
    Output("exceptions-table", "children", allow_duplicate=True),
    Output("exception-count-badge", "children", allow_duplicate=True),
    Input({"type": "resolve-btn", "index": ALL}, "n_clicks"),
    Input({"type": "escalate-btn", "index": ALL}, "n_clicks"),
    Input({"type": "writeoff-btn", "index": ALL}, "n_clicks"),
    prevent_initial_call=True
)
def handle_resolution_action(resolve_clicks, escalate_clicks, writeoff_clicks):
    """Handle resolution button clicks and update workflow tables"""
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate

    all_clicks = (resolve_clicks or []) + (escalate_clicks or []) + (writeoff_clicks or [])
    if not any(c for c in all_clicks if c):
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id']
    if '.n_clicks' not in triggered_id:
        raise PreventUpdate

    try:
        id_dict = json.loads(triggered_id.replace('.n_clicks', ''))
        action_type = id_dict.get('type')
        # Index now contains JSON with full exception data
        exc_data_str = id_dict.get('index', '{}')
        exc_data = json.loads(exc_data_str) if isinstance(exc_data_str, str) else exc_data_str

        po_id = exc_data.get('po_id', '')
        invoice_id = exc_data.get('invoice_id', '')
        exception_type = exc_data.get('exception_type', 'Unknown')
        variance_amount = float(exc_data.get('variance_amount', 0))

        if not po_id or not action_type:
            raise PreventUpdate

        # Perform action based on button type
        show_escalated = True
        print(f"[DEBUG] Action: {action_type} on PO: {po_id}, Type: {exception_type}, Variance: {variance_amount}")

        if action_type == "escalate-btn":
            # Escalate to Lakebase with actual exception data
            result = lakebase_client.escalate_exception(
                po_id=po_id,
                invoice_id=invoice_id,
                exception_type=exception_type,
                variance_amount=variance_amount,
                user="app_user",
                notes=f"Escalated for review: {exception_type}"
            )
            print(f"[DEBUG] Escalate result: {result}")
            message = f"✓ Escalated: {po_id}" if result.get("success") else f"Error: {result.get('error')}"
            show_escalated = True
        elif action_type == "resolve-btn":
            # First escalate if not already, then resolve
            lakebase_client.escalate_exception(po_id, invoice_id, exception_type, variance_amount, "app_user")
            lakebase_client.update_exception_status(po_id, "RESOLVED", "app_user", "Quick resolve via app")
            message = f"✓ Resolved: {po_id}"
            show_escalated = False
        elif action_type == "writeoff-btn":
            lakebase_client.escalate_exception(po_id, invoice_id, exception_type, variance_amount, "app_user")
            lakebase_client.update_exception_status(po_id, "WRITTEN_OFF", "app_user", "Written off via app")
            message = f"✓ Written off: {po_id}"
            show_escalated = False
        else:
            message = "Unknown action"
            show_escalated = True

        # Refresh all tables
        esc_style = {"display": "block"} if show_escalated else {"display": "none"}
        res_style = {"display": "none"} if show_escalated else {"display": "block"}

        # Refresh main exceptions list (excludes items in Lakebase)
        main_table, count = refresh_main_exceptions_table()

        return (True, message,
                load_exceptions_by_status("ESCALATED"),
                load_exceptions_by_status("RESOLVED"),
                esc_style, res_style,
                main_table, count)

    except (json.JSONDecodeError, KeyError) as e:
        print(f"[DEBUG] Parse error: {e}")
        raise PreventUpdate
    except Exception as e:
        print(f"[DEBUG] Action error: {e}")
        return (
            True,                # toast is_open
            f"Error: {str(e)}",  # toast message
            dash.no_update,      # escalated table
            dash.no_update,      # resolved table
            dash.no_update,      # escalated section style
            dash.no_update,      # resolved section style
            dash.no_update,      # main exceptions table
            dash.no_update       # exception count badge
        )


# Resolution Modal Callbacks
@callback(
    Output("resolution-modal", "is_open"),
    Output("resolution-modal-title", "children"),
    Output("resolution-modal-body", "children"),
    Output("selected-escalation-store", "data"),
    Input({"type": "open-resolution-modal", "index": ALL}, "n_clicks"),
    Input("resolution-modal-cancel", "n_clicks"),
    State("resolution-modal", "is_open"),
    prevent_initial_call=True
)
def toggle_resolution_modal(open_clicks, cancel_click, is_open):
    """Open resolution modal with exception-specific content"""
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id']

    # Handle cancel button
    if "resolution-modal-cancel" in triggered_id:
        return False, "", "", None

    # Handle open button
    if not any(c for c in (open_clicks or []) if c):
        raise PreventUpdate

    try:
        id_str = triggered_id.replace('.n_clicks', '')
        id_dict = json.loads(id_str)
        exc_data = json.loads(id_dict.get('index', '{}'))

        po_id = exc_data.get('po_id', '')
        exc_type = exc_data.get('exception_type', '')
        variance = exc_data.get('variance_amount', 0)

        # Build modal content based on exception type
        title = f"Resolve: {po_id}"

        # Exception-specific resolution actions
        resolution_options = {
            "Missing GR": {
                "icon": "fa-truck",
                "color": COLOR_SUCCESS,
                "description": "Goods Receipt is missing for this PO.",
                "actions": [
                    {"id": "upload-gr", "label": "Upload Goods Receipt", "icon": "fa-upload", "resolution": "GR uploaded via app"},
                    {"id": "confirm-delivery", "label": "Confirm Delivery Received", "icon": "fa-check", "resolution": "Delivery confirmed manually"},
                    {"id": "cancel-po", "label": "Cancel PO (No Delivery)", "icon": "fa-times", "resolution": "PO cancelled - no delivery"},
                ]
            },
            "Missing Invoice": {
                "icon": "fa-file-invoice",
                "color": COLOR_WARNING,
                "description": "Invoice is missing for this PO.",
                "actions": [
                    {"id": "upload-invoice", "label": "Upload Invoice", "icon": "fa-upload", "resolution": "Invoice uploaded via app"},
                    {"id": "request-invoice", "label": "Request from Supplier", "icon": "fa-paper-plane", "resolution": "Invoice requested from supplier"},
                    {"id": "waive-invoice", "label": "Waive Invoice Requirement", "icon": "fa-ban", "resolution": "Invoice requirement waived"},
                ]
            },
            "Price Variance": {
                "icon": "fa-dollar-sign",
                "color": COLOR_DANGER,
                "description": f"Price variance of ${abs(variance):,.2f} detected.",
                "actions": [
                    {"id": "approve-variance", "label": "Approve Variance", "icon": "fa-check-circle", "resolution": "Price variance approved"},
                    {"id": "adjust-invoice", "label": "Request Invoice Adjustment", "icon": "fa-edit", "resolution": "Invoice adjustment requested"},
                    {"id": "credit-memo", "label": "Issue Credit Memo", "icon": "fa-receipt", "resolution": "Credit memo issued"},
                ]
            },
            "Quantity Variance": {
                "icon": "fa-boxes",
                "color": COLOR_WARNING,
                "description": f"Quantity variance of ${abs(variance):,.2f} detected.",
                "actions": [
                    {"id": "approve-qty", "label": "Approve Quantity Difference", "icon": "fa-check-circle", "resolution": "Quantity variance approved"},
                    {"id": "partial-receipt", "label": "Record Partial Receipt", "icon": "fa-truck-loading", "resolution": "Partial receipt recorded"},
                    {"id": "reject-shipment", "label": "Reject & Return", "icon": "fa-undo", "resolution": "Shipment rejected and returned"},
                ]
            },
        }

        opts = resolution_options.get(exc_type, {
            "icon": "fa-question-circle",
            "color": COLOR_MUTED,
            "description": f"Exception type: {exc_type}",
            "actions": [
                {"id": "generic-resolve", "label": "Mark as Resolved", "icon": "fa-check", "resolution": "Resolved via app"},
            ]
        })

        body = html.Div([
            # Exception summary
            dbc.Alert([
                html.I(className=f"fas {opts['icon']} me-2"),
                html.Strong(exc_type),
                html.Span(f" - {opts['description']}", className="ms-1"),
            ], color="light", className="border"),

            # Resolution actions
            html.H6("Select Resolution Action:", className="mt-3 mb-2"),
            html.Div([
                dbc.RadioItems(
                    id="resolution-action-select",
                    options=[
                        {"label": html.Span([html.I(className=f"fas {a['icon']} me-2"), a['label']]),
                         "value": a['resolution']}
                        for a in opts['actions']
                    ],
                    value=opts['actions'][0]['resolution'],
                    className="mb-3"
                ),
            ]),

            # Optional notes
            html.H6("Notes (optional):", className="mt-3 mb-2"),
            dbc.Textarea(id="resolution-notes", placeholder="Add any additional notes...", rows=2),

            # Simulated file upload (for demo)
            html.Div([
                html.H6("Attach Document:", className="mt-3 mb-2"),
                dcc.Upload(
                    id="resolution-upload",
                    children=html.Div([
                        html.I(className="fas fa-cloud-upload-alt me-2"),
                        "Drag & drop or click to upload"
                    ]),
                    style={
                        "width": "100%", "height": "60px", "lineHeight": "60px",
                        "borderWidth": "2px", "borderStyle": "dashed", "borderRadius": "8px",
                        "borderColor": COLOR_MUTED, "textAlign": "center", "cursor": "pointer"
                    },
                ),
                html.Small("For demo: upload simulated", className="text-muted"),
            ]) if exc_type in ("Missing GR", "Missing Invoice") else html.Div(),
        ])

        return True, title, body, exc_data

    except Exception as e:
        return False, "", f"Error: {str(e)}", None


@callback(
    Output("resolution-toast", "is_open", allow_duplicate=True),
    Output("resolution-toast", "children", allow_duplicate=True),
    Output("escalated-table", "children", allow_duplicate=True),
    Output("resolved-exceptions-table", "children", allow_duplicate=True),
    Output("resolution-modal", "is_open", allow_duplicate=True),
    Output("escalated-section", "style", allow_duplicate=True),
    Output("resolved-section", "style", allow_duplicate=True),
    Input("resolution-modal-confirm", "n_clicks"),
    State("selected-escalation-store", "data"),
    State("resolution-action-select", "value"),
    State("resolution-notes", "value"),
    prevent_initial_call=True
)
def confirm_resolution(n_clicks, exc_data, resolution_action, notes):
    """Handle resolution confirmation"""
    if not n_clicks or not exc_data:
        raise PreventUpdate

    po_id = exc_data.get('po_id', '')
    exc_type = exc_data.get('exception_type', '')

    # Build resolution string
    resolution = resolution_action or "Resolved via app"
    if notes:
        resolution += f" | Notes: {notes}"

    try:
        # Update exception status in Lakebase
        lakebase_client.update_exception_status(po_id, "RESOLVED", "app_user", resolution)

        # Log to audit
        lakebase_client.log_audit(
            entity_type="escalation",
            entity_id=po_id,
            action="RESOLVE",
            performed_by="app_user",
            notes=resolution,
            old_value=json.dumps({"status": "ESCALATED", "type": exc_type}),
            new_value=json.dumps({"status": "RESOLVED", "resolution": resolution_action})
        )

        # Refresh workflow tables and show Resolved section
        message = f"✓ Resolved {po_id}: {resolution_action}"
        return (True, message,
                load_exceptions_by_status("ESCALATED"),
                load_exceptions_by_status("RESOLVED"),
                False,
                {"display": "none"},
                {"display": "block"})

    except Exception as e:
        return (
            True,                # toast is_open
            f"Error: {str(e)}",  # toast message
            dash.no_update,      # escalated table
            dash.no_update,      # resolved table
            False,               # modal is_open (close it)
            dash.no_update,      # escalated section style
            dash.no_update       # resolved section style
        )


# Tab button switching for Exception Workflow
@callback(
    Output("escalated-section", "style"),
    Output("resolved-section", "style"),
    Output("tab-escalated-btn", "outline"),
    Output("tab-resolved-btn", "outline"),
    Input("tab-escalated-btn", "n_clicks"),
    Input("tab-resolved-btn", "n_clicks"),
    prevent_initial_call=True
)
def switch_exception_tab(esc_clicks, res_clicks):
    """Switch between Escalated and Resolved sections"""
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id'].split('.')[0]

    if triggered_id == "tab-escalated-btn":
        return ({"display": "block"}, {"display": "none"}, False, True)
    elif triggered_id == "tab-resolved-btn":
        return ({"display": "none"}, {"display": "block"}, True, False)
    else:
        raise PreventUpdate


def load_exceptions_by_status(status):
    """Helper to load exceptions by status from Lakebase"""
    try:
        print(f"[DEBUG] Loading exceptions with status: {status}")
        if status == "OPEN":
            exceptions = lakebase_client.get_match_exceptions(status="OPEN")
        elif status == "ESCALATED":
            exceptions = lakebase_client.get_escalated_exceptions()
        elif status == "RESOLVED":
            exceptions = lakebase_client.get_match_exceptions(status="RESOLVED")
        else:
            exceptions = []

        print(f"[DEBUG] Found {len(exceptions) if exceptions else 0} {status} exceptions")

        if not exceptions:
            status_labels = {"OPEN": "open", "ESCALATED": "escalated", "RESOLVED": "resolved"}
            return html.P(f"No {status_labels.get(status, '')} exceptions",
                         className="text-muted text-center py-3")

        rows = []
        for exc in exceptions:
            po_id = exc.get('po_id', '')
            exc_type = exc.get('exception_type', '')
            variance = float(exc.get('variance_amount') or 0)

            # Different row content based on status
            if status == "OPEN":
                # Open items can be escalated
                exc_data = json.dumps({
                    "po_id": po_id,
                    "exception_type": exc_type,
                    "variance_amount": variance,
                    "invoice_id": exc.get('invoice_id', '')
                })
                action_btn = dbc.Button([html.I(className="fas fa-flag me-1"), "Escalate"],
                                        id={"type": "escalate-from-open", "index": exc_data},
                                        color="warning", size="sm", outline=True)
                date_col = str(exc.get('created_at', ''))[:16]
                date_label = "Created"
            elif status == "ESCALATED":
                # Escalated items can be reviewed/resolved
                exc_data = json.dumps({
                    "po_id": po_id,
                    "exception_type": exc_type,
                    "variance_amount": variance,
                    "invoice_id": exc.get('invoice_id', '')
                })
                action_btn = dbc.Button([html.I(className="fas fa-clipboard-check me-1"), "Review"],
                                        id={"type": "open-resolution-modal", "index": exc_data},
                                        color="primary", size="sm", outline=True)
                date_col = str(exc.get('resolved_at', ''))[:16]
                date_label = "Escalated"
            else:  # RESOLVED
                action_btn = html.Span([
                    html.I(className="fas fa-check-circle me-1", style={"color": COLOR_SUCCESS}),
                ], title=exc.get('resolution', 'Resolved'))
                date_col = str(exc.get('resolved_at', ''))[:16]
                date_label = "Resolved"

            rows.append(html.Tr([
                html.Td(po_id[:15], className="small"),
                html.Td([
                    dbc.Badge(exc_type, color="light", text_color="dark", className="small")
                ], className="small"),
                html.Td(f"${variance:,.0f}", className="small"),
                html.Td(date_col, className="small text-muted"),
                html.Td(action_btn, className="text-end") if status != "RESOLVED" else
                    html.Td([
                        html.Small(exc.get('resolution', '')[:30] + "..." if len(exc.get('resolution', '')) > 30 else exc.get('resolution', ''),
                                  className="text-muted", title=exc.get('resolution', ''))
                    ], className="small")
            ]))

        date_headers = {"OPEN": "Created", "ESCALATED": "Escalated", "RESOLVED": "Resolved"}
        last_col = "" if status != "RESOLVED" else "Resolution"

        return dbc.Table([
            html.Thead(html.Tr([
                html.Th("PO ID", className="small"),
                html.Th("Type", className="small"),
                html.Th("Variance", className="small"),
                html.Th(date_headers.get(status, "Date"), className="small"),
                html.Th(last_col, className="small"),
            ])),
            html.Tbody(rows)
        ], striped=True, hover=True, size="sm", className="mb-0")

    except Exception as e:
        return dbc.Alert(f"Error loading {status} exceptions: {str(e)}", color="warning")


def load_escalated_items():
    """Backward compatible wrapper"""
    return load_exceptions_by_status("ESCALATED"), "0"


@callback(
    Output("escalated-table", "children"),
    Output("resolved-exceptions-table", "children"),
    Input("url", "pathname"),
)
def update_workflow_tables(pathname):
    """Load workflow tables on page load - only triggered by URL change, not tab clicks"""
    if pathname != "/matching":
        raise PreventUpdate
    return (
        load_exceptions_by_status("ESCALATED"),
        load_exceptions_by_status("RESOLVED")
    )


@callback(Output("audit-log-table", "children"), Input("url", "pathname"))
def update_audit_log(pathname):
    if pathname != "/audit":
        raise PreventUpdate

    try:
        logs = lakebase_client.get_audit_log(limit=30)
        if not logs:
            return dbc.Alert("No audit log entries found.", color="info")
    except Exception as e:
        return dbc.Alert([
            html.Strong("Lakebase Connection Error: "),
            str(e)
        ], color="danger")

    # Action badge colors
    action_colors = {
        'APPROVE': 'success', 'REJECT': 'danger', 'ESCALATE': 'warning',
        'RESOLVE': 'info', 'ADJUST': 'primary', 'WRITE_OFF': 'secondary',
        'CREATE': 'success', 'UPDATE': 'info', 'DELETE': 'danger'
    }

    rows = []
    for log in logs:
        action = log.get('action', '')
        notes = log.get('notes', '') or ''
        entity_type = log.get('entity_type', '')
        entity_id = log.get('entity_id', '')

        # Format timestamp
        timestamp = str(log.get('performed_at', ''))[:19]

        # Entity display with ID
        entity_display = html.Div([
            html.Span(entity_type, className="fw-bold"),
            html.Br(),
            html.Small(entity_id, className="text-muted") if entity_id else None
        ])

        # Action badge
        action_badge = dbc.Badge(action, color=action_colors.get(action, 'secondary'))

        rows.append(html.Tr([
            html.Td(timestamp, className="small text-nowrap", style={"width": "140px"}),
            html.Td(entity_display, style={"width": "120px"}),
            html.Td(action_badge, style={"width": "90px"}),
            html.Td(log.get('performed_by', ''), className="small", style={"width": "100px"}),
            html.Td(notes, className="small", style={"wordWrap": "break-word", "whiteSpace": "normal"}),
        ]))

    return dbc.Table([
        html.Thead(html.Tr([
            html.Th("Timestamp", className="small"),
            html.Th("Entity", className="small"),
            html.Th("Action", className="small"),
            html.Th("User", className="small"),
            html.Th("Notes", className="small", style={"width": "50%"}),
        ]), style={"backgroundColor": "#f8f9fa"}),
        html.Tbody(rows)
    ], striped=True, hover=True, responsive=True, className="small")


# ==================== COMPLIANCE INTELLIGENCE CALLBACKS ====================
@callback(
    Output("compliance-kpis", "children"),
    Output("compliance-filter-supplier", "options"),
    Output("expiring-alerts", "children"),
    Output("compliance-gaps-table", "children"),
    Output("gaps-count-badge", "children"),
    Input("url", "pathname"),
    Input("refresh-compliance-btn", "n_clicks"),
)
def load_compliance_page_data(pathname, refresh_clicks):
    """Load compliance KPIs and supporting data when page loads"""
    if pathname != "/compliance":
        raise PreventUpdate

    try:
        # Get KPI summary
        summary = document_client.get_compliance_summary()

        kpi_cards = dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(summary.get("suppliers_monitored", 0), className="mb-0",
                                style={"color": COLOR_DARK}),
                        html.Small("Suppliers Monitored", className="text-muted", id="tooltip-suppliers-monitored", style={"cursor": "help"}),
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_DARK}"}),
                dbc.Tooltip(
                    "Total number of suppliers with active compliance tracking. These suppliers have submitted certifications or are required to maintain specific compliance documents.",
                    target="tooltip-suppliers-monitored", placement="bottom"
                ),
            ], md=3),

            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(f"{summary.get('valid_pct', 0):.0f}%", className="mb-0",
                                style={"color": COLOR_SUCCESS}),
                        html.Small("Valid Certifications", className="text-muted", id="tooltip-valid-certs", style={"cursor": "help"}),
                        html.Div(f"{summary.get('valid_count', 0)} of {summary.get('total_certifications', 0)}",
                                 className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_SUCCESS}"}),
                dbc.Tooltip(
                    "Percentage of supplier certifications that are current and valid (not expired). Includes ISO 9001 quality, ISO 14001 environmental, safety certificates, and audit reports.",
                    target="tooltip-valid-certs", placement="bottom"
                ),
            ], md=3),

            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(summary.get("expiring_count", 0), className="mb-0",
                                style={"color": COLOR_WARNING}),
                        html.Small("Expiring Soon", className="text-muted", id="tooltip-expiring-soon", style={"cursor": "help"}),
                        html.Div("< 90 days", className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_WARNING}"}),
                dbc.Tooltip(
                    "Certifications expiring within 90 days. Proactively request renewals from suppliers to avoid compliance gaps that could disrupt purchasing.",
                    target="tooltip-expiring-soon", placement="bottom"
                ),
            ], md=3),

            dbc.Col([
                dbc.Card([
                    dbc.CardBody([
                        html.H3(summary.get("total_gaps", 0), className="mb-0",
                                style={"color": COLOR_DANGER}),
                        html.Small("Compliance Gaps", className="text-muted", id="tooltip-compliance-gaps", style={"cursor": "help"}),
                        html.Div(f"Avg Score: {summary.get('avg_audit_score', 0):.0f}",
                                 className="small text-muted")
                    ], className="text-center py-2")
                ], className="shadow-sm", style={"border": f"2px solid {COLOR_DANGER}"}),
                dbc.Tooltip(
                    "Missing or expired certifications that need attention. Gaps may require supplier outreach or could trigger purchase blocks per company policy.",
                    target="tooltip-compliance-gaps", placement="bottom"
                ),
            ], md=3),
        ])

        # Get supplier dropdown options
        suppliers = document_client.get_supplier_dropdown_options()
        supplier_options = [{"label": f"{s['supplier_id']} - {s['supplier_name']}", "value": s['supplier_id']}
                          for s in suppliers]

        # Get expiring certifications
        expiring = document_client.get_expiring_certifications(days=90)
        if expiring:
            expiring_items = []
            for exp in expiring[:5]:
                days_left = exp.get('days_until_expiry')
                days_left = int(days_left) if days_left is not None else 0
                expiring_items.append(html.Div([
                    html.Div([
                        dbc.Badge(f"{days_left}d",
                                  color="warning" if days_left > 30 else "danger",
                                  className="me-2"),
                        html.Span(exp.get('supplier_name', '')[:20], className="small"),
                    ]),
                    html.Div([
                        html.Small(exp.get('certification_type', '').replace('_', ' '),
                                   className="text-muted"),
                        html.Small(f" - {exp.get('expiry_date', '')}", className="text-muted"),
                    ]),
                ], className="mb-2 pb-2 border-bottom"))
            expiring_content = html.Div(expiring_items)
        else:
            expiring_content = html.P("No certifications expiring soon", className="text-muted small mb-0")

        # Get compliance gaps
        gaps = document_client.get_compliance_gaps()
        gaps_count = len(gaps) if gaps else 0
        if gaps:
            gaps_rows = []
            for gap in gaps[:15]:
                gaps_rows.append(html.Tr([
                    html.Td(gap.get('supplier_name', '')[:20], className="small"),
                    html.Td(dbc.Badge(gap.get('certification_type', '').replace('_', ' '),
                                     color="light", text_color="dark"), className="small"),
                    html.Td(gap.get('gap', '')[:60] + "..." if len(gap.get('gap', '')) > 60 else gap.get('gap', ''),
                           className="small"),
                ]))
            gaps_table = dbc.Table([
                html.Thead(html.Tr([
                    html.Th("Supplier", className="small"),
                    html.Th("Type", className="small"),
                    html.Th("Finding", className="small"),
                ])),
                html.Tbody(gaps_rows)
            ], striped=True, hover=True, size="sm", className="mb-0")
        else:
            gaps_table = html.P("No compliance gaps identified", className="text-muted small mb-0")

        return kpi_cards, supplier_options, expiring_content, gaps_table, str(gaps_count)

    except Exception as e:
        error_card = dbc.Alert(f"Error loading compliance data: {str(e)}", color="danger")
        return error_card, [], html.P("Error", className="text-danger"), html.P("Error", className="text-danger"), "!"


@callback(
    Output("compliance-table", "children"),
    Input("url", "pathname"),
    Input("refresh-compliance-btn", "n_clicks"),
    Input("compliance-filter-status", "value"),
    Input("compliance-filter-type", "value"),
    Input("compliance-filter-supplier", "value"),
)
def update_compliance_table(pathname, refresh_clicks, status_filter, type_filter, supplier_filter):
    """Load and filter compliance records"""
    if pathname != "/compliance":
        raise PreventUpdate

    try:
        records = document_client.get_compliance_records(
            status_filter=status_filter,
            cert_type_filter=type_filter,
            supplier_filter=supplier_filter
        )

        if not records:
            return dbc.Alert("No compliance records found matching filters.", color="info")

        # Status badge colors
        status_colors = {
            "VALID": "success",
            "EXPIRING_SOON": "warning",
            "EXPIRED": "danger",
            "MISSING": "secondary",
            "COMPLETED": "info",
        }

        rows = []
        for rec in records:
            status = rec.get('status', '')
            cert_type = rec.get('certification_type', '').replace('_', ' ')
            audit_score = rec.get('audit_score')

            # Build score display for audits
            score_display = ""
            if rec.get('certification_type') == 'AUDIT' and audit_score:
                score_color = COLOR_SUCCESS if audit_score >= 85 else COLOR_WARNING if audit_score >= 70 else COLOR_DANGER
                score_display = html.Span(f"{audit_score:.0f}", style={"color": score_color, "fontWeight": "600"})
            else:
                score_display = "—"

            # Expiry display
            if rec.get('expiry_date'):
                days_left = rec.get('days_until_expiry')
                days_left = int(days_left) if days_left is not None else 0
                expiry_display = html.Div([
                    html.Div(str(rec.get('expiry_date'))[:10], className="small"),
                    html.Small(f"{days_left}d",
                              className=f"{'text-danger' if days_left < 0 else 'text-muted'}")
                ])
            elif rec.get('certification_type') == 'AUDIT':
                expiry_display = html.Small("N/A", className="text-muted")
            else:
                expiry_display = html.Small("—", className="text-muted")

            rows.append(html.Tr([
                html.Td([
                    html.Div(rec.get('supplier_name', '')[:18], className="fw-bold"),
                    html.Small(rec.get('supplier_id', ''), className="text-muted"),
                ]),
                html.Td(dbc.Badge(cert_type, color="light", text_color="dark")),
                html.Td(dbc.Badge(status, color=status_colors.get(status, "secondary"))),
                html.Td(expiry_display),
                html.Td(score_display),
            ], id={"type": "compliance-row", "index": rec.get('compliance_id', '')},
               style={"cursor": "pointer"},
               className="compliance-row"))

        return dbc.Table([
            html.Thead(html.Tr([
                html.Th("Supplier", className="small"),
                html.Th("Type", className="small"),
                html.Th("Status", className="small"),
                html.Th("Expiry", className="small"),
                html.Th("Score", className="small"),
            ]), style={"backgroundColor": "#f8f9fa"}),
            html.Tbody(rows)
        ], striped=True, hover=True, size="sm", className="mb-0")

    except Exception as e:
        return dbc.Alert(f"Error: {str(e)}", color="danger")


@callback(
    Output("compliance-details", "children"),
    Input({"type": "compliance-row", "index": ALL}, "n_clicks"),
    prevent_initial_call=True
)
def show_compliance_details(n_clicks):
    """Show details when a compliance row is clicked"""
    ctx = dash.callback_context
    if not ctx.triggered or not any(n_clicks):
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id']
    if '.n_clicks' not in triggered_id:
        raise PreventUpdate

    try:
        id_dict = json.loads(triggered_id.replace('.n_clicks', ''))
        compliance_id = id_dict.get('index')
        if not compliance_id:
            raise PreventUpdate

        # Get compliance details
        records = document_client.get_compliance_records()
        record = next((r for r in records if r.get('compliance_id') == compliance_id), None)

        if not record:
            return html.P("Details not found", className="text-muted")

        cert_type = record.get('certification_type', '').replace('_', ' ')
        status = record.get('status', '')
        status_colors = {"VALID": COLOR_SUCCESS, "EXPIRING_SOON": COLOR_WARNING,
                        "EXPIRED": COLOR_DANGER, "MISSING": COLOR_MUTED, "COMPLETED": COLOR_INFO}

        details_content = [
            # Header
            html.Div([
                dbc.Badge(status, style={"backgroundColor": status_colors.get(status, "#6b7280")}, className="mb-2"),
                html.H5(record.get('supplier_name', ''), className="mb-1"),
                html.Small(cert_type, className="text-muted d-block"),
            ], className="mb-3"),

            # Certificate details
            html.Div([
                html.Small("Certificate #: ", className="text-muted"),
                html.Span(record.get('certificate_number', 'N/A') or 'N/A', className="fw-bold"),
            ], className="mb-1"),

            html.Div([
                html.Small("Certifying Body: ", className="text-muted"),
                html.Span(record.get('certifying_body', 'N/A') or 'N/A'),
            ], className="mb-1"),

            html.Div([
                html.Small("Scope: ", className="text-muted"),
                html.Span(record.get('scope', 'N/A') or 'N/A', className="small"),
            ], className="mb-2"),

            # Dates
            dbc.Row([
                dbc.Col([
                    html.Small("Issue Date", className="text-muted d-block"),
                    html.Span(str(record.get('issue_date', 'N/A'))[:10] if record.get('issue_date') else 'N/A'),
                ], width=6),
                dbc.Col([
                    html.Small("Expiry Date", className="text-muted d-block"),
                    html.Span(str(record.get('expiry_date', 'N/A'))[:10] if record.get('expiry_date') else 'N/A',
                             className=f"{'text-danger fw-bold' if (record.get('days_until_expiry') or 0) < 0 else ''}"),
                ], width=6),
            ], className="mb-3"),
        ]

        # Audit score if applicable
        if record.get('certification_type') == 'AUDIT' and record.get('audit_score'):
            score = record.get('audit_score')
            score_color = COLOR_SUCCESS if score >= 85 else COLOR_WARNING if score >= 70 else COLOR_DANGER
            details_content.append(html.Div([
                html.Small("Audit Score: ", className="text-muted"),
                html.Span(f"{score:.0f}/100", style={"color": score_color, "fontWeight": "600", "fontSize": "1.2rem"}),
            ], className="mb-2"))

        # Compliance gaps
        gaps = record.get('compliance_gaps')
        if gaps and len(gaps) > 0:
            details_content.append(html.Div([
                html.Small("Findings:", className="text-muted d-block mb-1"),
                html.Ul([html.Li(g, className="small") for g in gaps], className="ps-3 mb-0"),
            ], className="mb-2"))

        # Source document with View PDF button
        if record.get('source_document_path'):
            doc_path = record.get('source_document_path', '')
            filename = doc_path.split('/')[-1] if doc_path else 'document.pdf'
            # Truncate long filenames
            display_filename = filename[:35] + '...' if len(filename) > 38 else filename
            # Build UC volume browser URL
            uc_url = f"{WORKSPACE_URL}/explore/data/volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/supplier_documents"

            details_content.append(
                html.Div([
                    html.Hr(className="my-2"),
                    # Filename on its own row
                    html.Div([
                        html.I(className="fas fa-file-pdf me-2 text-danger"),
                        html.Small(display_filename, className="text-muted", title=filename),
                    ], className="mb-2"),
                    # View and Delete buttons
                    dbc.Row([
                        dbc.Col([
                            dbc.Button(
                                [html.I(className="fas fa-eye me-1"), "View PDF"],
                                id={"type": "view-pdf-btn", "index": json.dumps({
                                    "path": doc_path,
                                    "name": filename,
                                    "supplier": record.get('supplier_name', ''),
                                    "cert_type": cert_type
                                })},
                                color="primary",
                                size="sm",
                                outline=True,
                                className="w-100"
                            ),
                        ], width=8),
                        dbc.Col([
                            dbc.Button(
                                [html.I(className="fas fa-trash-alt")],
                                id={"type": "delete-record-btn", "index": json.dumps({
                                    "compliance_id": record.get('compliance_id', ''),
                                    "supplier_name": record.get('supplier_name', ''),
                                    "cert_type": cert_type
                                })},
                                color="danger",
                                size="sm",
                                outline=True,
                                className="w-100",
                                title="Delete record and file"
                            ),
                        ], width=4),
                    ], className="g-1"),
                ], className="mt-2")
            )

        # Delete confirmation area
        details_content.append(html.Div(id="delete-confirmation-area"))

        return html.Div(details_content)

    except Exception as e:
        return dbc.Alert(f"Error loading details: {str(e)}", color="danger")


@callback(
    Output("upload-result", "children"),
    Output("extracted-data-store", "data"),
    Input("compliance-upload", "contents"),
    State("compliance-upload", "filename"),
    prevent_initial_call=True
)
def handle_document_upload(contents, filename):
    """Handle document upload and AI analysis"""
    if not contents or not filename:
        raise PreventUpdate

    import base64

    try:
        # Decode the uploaded file
        content_type, content_string = contents.split(',')
        decoded = base64.b64decode(content_string)

        # Analyze the document with AI
        result = document_client.analyze_uploaded_document(decoded, filename)

        if result.get('success'):
            data = result.get('data', {})
            cert_type = data.get('document_type', 'UNKNOWN').replace('_', ' ')
            supplier_name = data.get('supplier_name', 'Unknown')

            # Status badge color
            status = data.get('status', 'PENDING')
            status_color = {
                'VALID': 'success',
                'EXPIRED': 'danger',
                'EXPIRING_SOON': 'warning',
                'COMPLETED': 'info',
            }.get(status, 'secondary')

            # Build compliance gaps display
            gaps = data.get('compliance_gaps', [])
            gaps_display = html.Div([
                html.Small("Findings: ", className="text-muted"),
                html.Span(f"{len(gaps)} identified" if gaps else "None", className="text-success" if not gaps else "text-warning"),
            ]) if cert_type == 'AUDIT' or gaps else None

            # Build audit score display
            audit_score = data.get('audit_score')
            score_display = html.Div([
                html.Small("Audit Score: ", className="text-muted"),
                html.Span(f"{audit_score}/100", className="fw-bold"),
            ]) if audit_score else None

            # Build the result card
            result_ui = html.Div([
                # Header
                html.Div([
                    html.I(className="fas fa-robot me-2", style={"color": COLOR_ACCENT}),
                    html.Strong("AI Extraction Complete"),
                ], className="mb-3 pb-2", style={"borderBottom": f"2px solid {COLOR_ACCENT}"}),

                # Extracted fields
                html.Div([
                    html.Div([
                        html.Small("Supplier:", className="text-muted d-block"),
                        html.Span(supplier_name, className="fw-bold"),
                    ], className="mb-2"),

                    html.Div([
                        html.Small("Document Type:", className="text-muted d-block"),
                        dbc.Badge(cert_type, color="info"),
                    ], className="mb-2"),

                    html.Div([
                        html.Small("Certificate #:", className="text-muted d-block"),
                        html.Span(data.get('certificate_number') or 'Not found', className="small"),
                    ], className="mb-2"),

                    html.Div([
                        html.Small("Certifying Body:", className="text-muted d-block"),
                        html.Span(data.get('certifying_body') or 'Not found', className="small"),
                    ], className="mb-2"),

                    dbc.Row([
                        dbc.Col([
                            html.Small("Issue Date:", className="text-muted d-block"),
                            html.Span(data.get('issue_date') or 'N/A', className="small"),
                        ], width=6),
                        dbc.Col([
                            html.Small("Expiry Date:", className="text-muted d-block"),
                            html.Span(data.get('expiry_date') or 'N/A', className="small"),
                        ], width=6),
                    ], className="mb-2"),

                    html.Div([
                        html.Small("Status:", className="text-muted d-block"),
                        dbc.Badge(status, color=status_color),
                    ], className="mb-2"),

                    score_display,
                    gaps_display,

                    # Scope (if available)
                    html.Div([
                        html.Small("Scope:", className="text-muted d-block"),
                        html.Small(data.get('scope', '')[:100] + ('...' if len(data.get('scope', '')) > 100 else ''),
                                   className="text-muted fst-italic"),
                    ], className="mb-3") if data.get('scope') else None,

                ], className="mb-3"),

                # Raw Parse Preview (collapsible)
                html.Div([
                    html.Details([
                        html.Summary([
                            html.I(className="fas fa-file-alt me-2"),
                            f"Raw Parse Output ({data.get('raw_parse_length', 0):,} chars)",
                        ], style={"cursor": "pointer", "fontSize": "0.85rem", "color": "#666"}),
                        html.Div([
                            html.Pre(
                                data.get('raw_parse_preview', 'No preview available'),
                                style={
                                    "backgroundColor": "#1e1e1e",
                                    "color": "#d4d4d4",
                                    "padding": "0.75rem",
                                    "borderRadius": "4px",
                                    "fontSize": "0.7rem",
                                    "maxHeight": "200px",
                                    "overflow": "auto",
                                    "whiteSpace": "pre-wrap",
                                    "wordBreak": "break-word",
                                    "marginTop": "0.5rem"
                                }
                            )
                        ])
                    ], open=False)
                ], className="mb-3"),

                # Save button
                html.Div([
                    dbc.Button([
                        html.I(className="fas fa-save me-2"),
                        "Save to Compliance System"
                    ], id="save-compliance-btn", color="success", size="sm", className="w-100"),
                    html.Small("This will add the record to your compliance tracking",
                               className="text-muted d-block text-center mt-1")
                ]),
            ], style={
                "backgroundColor": "#f8f9fa",
                "padding": "1rem",
                "borderRadius": "8px",
                "border": f"1px solid {COLOR_ACCENT}"
            })

            return result_ui, data
        else:
            error_ui = dbc.Alert([
                html.I(className="fas fa-exclamation-triangle me-2"),
                f"Analysis failed: {result.get('error', 'Unknown error')}"
            ], color="danger", className="mt-2")
            return error_ui, None

    except Exception as e:
        error_ui = dbc.Alert([
            html.I(className="fas fa-exclamation-circle me-2"),
            f"Upload error: {str(e)}"
        ], color="danger", className="mt-2")
        return error_ui, None


@callback(
    Output("save-result", "children"),
    Output("compliance-upload", "contents", allow_duplicate=True),
    Input("save-compliance-btn", "n_clicks"),
    Input("replace-record-btn", "n_clicks"),
    State("extracted-data-store", "data"),
    State("duplicate-record-store", "data"),
    prevent_initial_call=True
)
def save_compliance_record(save_clicks, replace_clicks, extracted_data, duplicate_data):
    """Save extracted compliance data to the database, with duplicate detection"""
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id'].split('.')[0]

    # Ensure a button was actually clicked (not just stale state)
    if triggered_id == "save-compliance-btn" and not save_clicks:
        raise PreventUpdate
    if triggered_id == "replace-record-btn" and not replace_clicks:
        raise PreventUpdate

    if not extracted_data:
        raise PreventUpdate

    try:
        supplier_name = extracted_data.get('supplier_name', 'Unknown')
        cert_number = extracted_data.get('certificate_number', '')

        # Check if this is a replace action
        if triggered_id == "replace-record-btn" and duplicate_data:
            # Delete existing record first
            existing_id = duplicate_data.get('compliance_id')
            if existing_id:
                document_client.delete_compliance_record(existing_id, delete_file=True)

        # Check for duplicates (only on initial save, not replace)
        if triggered_id == "save-compliance-btn":
            dup_check = document_client.check_duplicate(cert_number, supplier_name)
            if dup_check.get('exists'):
                existing = dup_check.get('existing_record', {})
                return html.Div([
                    dbc.Alert([
                        html.Div([
                            html.I(className="fas fa-exclamation-triangle me-2 text-warning"),
                            html.Strong("Duplicate Found"),
                        ], className="mb-2"),
                        html.Div([
                            html.Small("A record already exists for ", className="text-muted"),
                            html.Strong(f"{supplier_name}"),
                            html.Small(f" with cert #{cert_number}", className="text-muted"),
                        ]),
                        html.Div([
                            html.Small("Existing ID: ", className="text-muted"),
                            html.Code(existing.get('compliance_id', 'N/A'), className="small"),
                        ], className="mb-2"),
                        html.Div([
                            dbc.Button([
                                html.I(className="fas fa-sync-alt me-1"),
                                "Replace Existing"
                            ], id="replace-record-btn", color="warning", size="sm", className="me-2"),
                            dbc.Button("Cancel", id="cancel-save-btn", color="secondary", size="sm", outline=True),
                        ], className="mt-2"),
                    ], color="warning", className="mt-2"),
                    # Store duplicate info for replace action
                    dcc.Store(id="duplicate-record-store", data=existing),
                ]), dash.no_update

        # Save to database
        result = document_client.save_compliance_record(extracted_data)

        if result.get('success'):
            action = "replaced" if triggered_id == "replace-record-btn" else "created"
            return dbc.Alert([
                html.Div([
                    html.I(className="fas fa-check-circle me-2 text-success"),
                    html.Strong(f"Record {'Replaced' if triggered_id == 'replace-record-btn' else 'Saved'} Successfully"),
                ], className="mb-2"),
                html.Div([
                    html.Small(f"Compliance record {action} for ", className="text-muted"),
                    html.Strong(supplier_name),
                ]),
                html.Div([
                    html.Small("ID: ", className="text-muted"),
                    html.Code(result.get('compliance_id'), className="small"),
                ], className="mb-2"),
                html.Div([
                    dbc.Button([
                        html.I(className="fas fa-table me-2"),
                        "View in Compliance Table"
                    ], href="/compliance", size="sm", color="primary", className="mt-2"),
                ]),
            ], color="success", className="mt-2"), None  # Clear upload to reset
        else:
            return dbc.Alert([
                html.I(className="fas fa-exclamation-triangle me-2"),
                f"Save failed: {result.get('error', 'Unknown error')}"
            ], color="danger", className="mt-2"), dash.no_update

    except Exception as e:
        return dbc.Alert([
            html.I(className="fas fa-exclamation-circle me-2"),
            f"Error: {str(e)}"
        ], color="danger", className="mt-2"), dash.no_update


@callback(
    Output("compliance-table", "children", allow_duplicate=True),
    Output("compliance-details", "children", allow_duplicate=True),
    Input({"type": "delete-record-btn", "index": ALL}, "n_clicks"),
    prevent_initial_call=True
)
def handle_delete_record(delete_clicks):
    """Handle delete button clicks from Document Details"""
    ctx = dash.callback_context
    if not ctx.triggered or not any(c for c in (delete_clicks or []) if c):
        raise PreventUpdate

    try:
        triggered_id = ctx.triggered[0]['prop_id']
        id_str = triggered_id.replace('.n_clicks', '')
        id_dict = json.loads(id_str)
        record_data = json.loads(id_dict.get('index', '{}'))

        compliance_id = record_data.get('compliance_id')
        supplier_name = record_data.get('supplier_name', 'Unknown')

        if not compliance_id:
            raise PreventUpdate

        # Delete the record
        result = document_client.delete_compliance_record(compliance_id, delete_file=True)

        if result.get('success'):
            # Refresh the compliance table
            records = document_client.get_compliance_records()

            # Build table inline (same logic as update_compliance_table)
            if not records:
                table = dbc.Alert("No compliance records found.", color="info")
            else:
                status_colors = {
                    "VALID": "success",
                    "EXPIRING_SOON": "warning",
                    "EXPIRED": "danger",
                    "MISSING": "secondary",
                    "COMPLETED": "info",
                }
                rows = []
                for rec in records:
                    status = rec.get('status', '')
                    cert_type = rec.get('certification_type', '').replace('_', ' ')
                    audit_score = rec.get('audit_score')

                    score_display = ""
                    if rec.get('certification_type') == 'AUDIT' and audit_score:
                        score_color = COLOR_SUCCESS if audit_score >= 85 else COLOR_WARNING if audit_score >= 70 else COLOR_DANGER
                        score_display = html.Span(f"{audit_score:.0f}", style={"color": score_color, "fontWeight": "600"})
                    else:
                        score_display = "—"

                    if rec.get('expiry_date'):
                        days_left = rec.get('days_until_expiry')
                        days_left = int(days_left) if days_left is not None else 0
                        expiry_display = html.Div([
                            html.Div(str(rec.get('expiry_date'))[:10], className="small"),
                            html.Small(f"{days_left}d", className=f"{'text-danger' if days_left < 0 else 'text-muted'}")
                        ])
                    elif rec.get('certification_type') == 'AUDIT':
                        expiry_display = html.Small("N/A", className="text-muted")
                    else:
                        expiry_display = html.Small("—", className="text-muted")

                    rows.append(html.Tr([
                        html.Td([
                            html.Div(rec.get('supplier_name', '')[:18], className="fw-bold"),
                            html.Small(rec.get('supplier_id', ''), className="text-muted"),
                        ]),
                        html.Td(dbc.Badge(cert_type, color="light", text_color="dark")),
                        html.Td(dbc.Badge(status, color=status_colors.get(status, "secondary"))),
                        html.Td(expiry_display),
                        html.Td(score_display),
                    ], id={"type": "compliance-row", "index": rec.get('compliance_id', '')},
                       style={"cursor": "pointer"},
                       className="compliance-row"))

                table = dbc.Table([
                    html.Thead(html.Tr([
                        html.Th("Supplier", className="small"),
                        html.Th("Type", className="small"),
                        html.Th("Status", className="small"),
                        html.Th("Expiry", className="small"),
                        html.Th("Score", className="small"),
                    ]), style={"backgroundColor": "#f8f9fa"}),
                    html.Tbody(rows)
                ], striped=True, hover=True, size="sm", className="mb-0")

            success_msg = dbc.Alert([
                html.I(className="fas fa-check-circle me-2"),
                f"Deleted record for {supplier_name}",
                html.Small(f" ({compliance_id})", className="text-muted"),
            ], color="success", duration=4000, dismissable=True)

            return table, success_msg
        else:
            return dash.no_update, dbc.Alert(f"Delete failed: {result.get('error')}", color="danger")

    except Exception as e:
        return dash.no_update, dbc.Alert(f"Error: {str(e)}", color="danger")


@callback(
    Output("pdf-preview-modal", "is_open"),
    Output("pdf-modal-title", "children"),
    Output("pdf-modal-body", "children"),
    Output("pdf-modal-uc-link", "href"),
    Input({"type": "view-pdf-btn", "index": ALL}, "n_clicks"),
    Input("pdf-modal-close", "n_clicks"),
    State("pdf-preview-modal", "is_open"),
    prevent_initial_call=True
)
def toggle_pdf_modal(view_clicks, close_click, is_open):
    """Handle PDF preview modal with in-app PDF display"""
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate

    triggered_id = ctx.triggered[0]['prop_id']

    # Handle close button
    if "pdf-modal-close" in triggered_id:
        return False, "", "", "#"

    # Handle view button
    if not any(c for c in (view_clicks or []) if c):
        raise PreventUpdate

    try:
        id_str = triggered_id.replace('.n_clicks', '')
        id_dict = json.loads(id_str)
        doc_data = json.loads(id_dict.get('index', '{}'))

        doc_path = doc_data.get('path', '')
        doc_name = doc_data.get('name', 'Document')
        supplier = doc_data.get('supplier', '')
        cert_type = doc_data.get('cert_type', '')

        # Build UC browser URL
        uc_url = f"{WORKSPACE_URL}/explore/data/volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/supplier_documents"

        title = f"{supplier} - {cert_type}"

        # Try to fetch and display the PDF inline
        pdf_result = document_client.get_pdf_content(doc_path)

        if pdf_result.get('success'):
            # PDF found - display inline with iframe
            b64_content = pdf_result.get('content', '')
            pdf_data_url = f"data:application/pdf;base64,{b64_content}"

            body = html.Div([
                # PDF viewer iframe
                html.Iframe(
                    src=pdf_data_url,
                    style={
                        "width": "100%",
                        "height": "500px",
                        "border": "1px solid #dee2e6",
                        "borderRadius": "8px"
                    }
                ),
                # Document info below
                html.Div([
                    html.Hr(),
                    dbc.Row([
                        dbc.Col([
                            html.Small("Document: ", className="text-muted"),
                            html.Span(doc_name, className="fw-bold"),
                        ], md=4),
                        dbc.Col([
                            html.Small("Type: ", className="text-muted"),
                            dbc.Badge(cert_type, color="primary"),
                        ], md=4),
                        dbc.Col([
                            html.Small("Size: ", className="text-muted"),
                            html.Span(f"{pdf_result.get('size', 0) / 1024:.1f} KB"),
                        ], md=4),
                    ]),
                ], className="mt-2"),
            ])
        else:
            # PDF preview unavailable - show document info with link to view in UC
            supplier_folder = doc_path.split('/')[-2] if '/' in doc_path else ''
            volume_url = f"{WORKSPACE_URL}/explore/data/volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/supplier_documents/{supplier_folder}"

            body = html.Div([
                # Document info card
                dbc.Card([
                    dbc.CardBody([
                        dbc.Row([
                            dbc.Col([
                                html.I(className="fas fa-file-pdf fa-4x", style={"color": "#dc3545"}),
                            ], width=2, className="text-center d-flex align-items-center justify-content-center"),
                            dbc.Col([
                                html.H5(doc_name, className="mb-1"),
                                html.P([
                                    html.Small("Supplier: ", className="text-muted"),
                                    html.Span(supplier, className="fw-bold"),
                                ], className="mb-1"),
                                html.P([
                                    html.Small("Type: ", className="text-muted"),
                                    dbc.Badge(cert_type, color="primary"),
                                ], className="mb-1"),
                                html.P([
                                    html.Small("Location: ", className="text-muted"),
                                    html.Code(doc_path, className="small", style={"fontSize": "0.75rem"}),
                                ], className="mb-0"),
                            ], width=10),
                        ])
                    ])
                ], className="mb-3"),

                # View in Unity Catalog button
                html.Div([
                    html.A(
                        dbc.Button([
                            html.I(className="fas fa-external-link-alt me-2"),
                            "View PDF in Unity Catalog"
                        ], color="primary", size="lg", className="w-100"),
                        href=volume_url,
                        target="_blank"
                    ),
                ], className="mb-3"),
            ])

        return True, title, body, uc_url

    except Exception as e:
        return False, "Error", html.P(f"Error: {str(e)}"), "#"


# ==================== GENIE ANALYTICS CALLBACKS ====================
def parse_markdown_text(text):
    """Convert markdown **bold** and list items to HTML elements"""
    import re
    if not text:
        return ""

    # First, handle the " - " list pattern by converting to actual line breaks
    # Split on " - " that appears to be a list item (preceded by text)
    text = re.sub(r'(\$[\d,]+\.?\d*)\s*-\s*', r'\1\n• ', text)  # After dollar amounts
    text = re.sub(r'\.\s+-\s+', '.\n• ', text)  # After sentences ending with period

    result = []
    lines = text.split('\n')

    for line_idx, line in enumerate(lines):
        if line_idx > 0:
            result.append(html.Br())

        # Now handle **bold** within each line
        parts = re.split(r'\*\*([^*]+)\*\*', line)
        for i, part in enumerate(parts):
            if i % 2 == 1:  # Odd indices are the bold text
                result.append(html.Strong(part))
            else:
                result.append(part)

    return result


@callback(
    Output("genie-chat-history", "children"),
    Output("genie-sql-display", "children"),
    Output("genie-results-table", "children"),
    Output("genie-result-status", "children"),
    Output("genie-conversation-store", "data"),
    Output("genie-question-input", "value"),
    Input("genie-ask-btn", "n_clicks"),
    Input("genie-question-input", "n_submit"),
    State("genie-question-input", "value"),
    State("genie-chat-history", "children"),
    State("genie-conversation-store", "data"),
    prevent_initial_call=True
)
def handle_genie_question(n_clicks, n_submit, question, chat_history, conv_state):
    """Handle Genie question and display results"""
    if (not n_clicks and not n_submit) or not question or not question.strip():
        raise PreventUpdate

    import os
    from databricks.sdk import WorkspaceClient

    try:
        # Get workspace client
        w = WorkspaceClient()
        space_id = os.getenv("GENIE_SPACE_ID", GENIE_SPACE_ID)

        # Check if Genie Space is configured
        if not space_id or space_id.strip() == "":
            error_message = html.Div([
                html.Div([
                    html.I(className="fas fa-exclamation-triangle me-2", style={"color": "#f59e0b"}),
                    html.Strong("Genie Space Not Configured"),
                ], className="mb-2"),
                html.P([
                    "The Genie Space has not been configured for this app. ",
                    "Please create a Genie Space in the Databricks UI and update the GENIE_SPACE_ID in app.yaml."
                ], className="mb-0"),
            ], style={
                "backgroundColor": "#fef3c7",
                "padding": "1rem",
                "borderRadius": "8px",
                "border": "1px solid #fcd34d",
            })
            return error_message, no_update, no_update, "Configuration Required", conv_state, ""

        # Add user message to chat
        user_message = html.Div([
            html.Div([
                html.I(className="fas fa-user me-2", style={"color": "#3b82f6"}),
                html.Strong("You"),
            ], className="mb-2"),
            html.P(question, className="mb-0", style={"color": "#1e293b"}),
        ], style={
            "backgroundColor": "#eff6ff",
            "padding": "1rem",
            "borderRadius": "8px",
            "border": "1px solid #bfdbfe",
            "marginBottom": "1rem"
        })

        # Start conversation or continue
        if conv_state.get("conversation_id"):
            # Continue existing conversation
            response = w.genie.create_message_and_wait(
                space_id=space_id,
                conversation_id=conv_state["conversation_id"],
                content=question
            )
        else:
            # Start new conversation
            response = w.genie.start_conversation_and_wait(
                space_id=space_id,
                content=question
            )
            conv_state["conversation_id"] = response.conversation_id

        # Process response
        genie_text = ""
        sql_query = None
        query_result = None
        message_id = None
        attachment_id = None

        if response.attachments:
            for attachment in response.attachments:
                if hasattr(attachment, 'text') and attachment.text:
                    genie_text = attachment.text.content
                if hasattr(attachment, 'query') and attachment.query:
                    sql_query = attachment.query.query
                    attachment_id = attachment.id if hasattr(attachment, 'id') else None

        # Try to get the message ID for fetching results
        if hasattr(response, 'id'):
            message_id = response.id

        # Try to fetch query results if we have the necessary IDs
        if sql_query and conv_state.get("conversation_id") and message_id and attachment_id:
            try:
                query_result = w.genie.get_message_query_result(
                    space_id=space_id,
                    conversation_id=conv_state["conversation_id"],
                    message_id=message_id,
                    attachment_id=attachment_id
                )
            except Exception:
                pass  # Results may not be available yet

        # Build Genie response message with parsed markdown
        parsed_text = parse_markdown_text(genie_text) if genie_text else "I've processed your query."

        genie_message = html.Div([
            html.Div([
                html.I(className="fas fa-robot me-2", style={"color": "#f59e0b"}),
                html.Strong("Genie"),
            ], className="mb-2"),
            html.Div(parsed_text, style={"color": "#475569", "lineHeight": "1.6"}),
        ], style={
            "backgroundColor": "white",
            "padding": "1rem",
            "borderRadius": "8px",
            "border": "1px solid #e2e8f0",
            "marginBottom": "1rem"
        })

        # Update chat history
        if isinstance(chat_history, list):
            new_history = chat_history + [user_message, genie_message]
        else:
            new_history = [chat_history, user_message, genie_message]

        # Build SQL display
        sql_display = None
        if sql_query:
            sql_display = html.Details([
                html.Summary([
                    html.I(className="fas fa-code me-2"),
                    "View Generated SQL"
                ], style={
                    "cursor": "pointer", "color": "#3b82f6", "fontWeight": "600", "marginBottom": "0.5rem"
                }),
                html.Pre(sql_query, style={
                    "backgroundColor": "#1e293b",
                    "color": "#e2e8f0",
                    "padding": "1rem",
                    "borderRadius": "8px",
                    "fontSize": "0.8rem",
                    "overflowX": "auto",
                    "whiteSpace": "pre-wrap",
                    "marginTop": "0.5rem"
                })
            ], open=True)

        # Build results table
        results_table = None
        status = "Ready"

        if query_result and hasattr(query_result, 'statement_response'):
            sr = query_result.statement_response
            if hasattr(sr, 'result') and sr.result and hasattr(sr.result, 'data_array'):
                columns = []
                if hasattr(sr, 'manifest') and sr.manifest and hasattr(sr.manifest, 'schema'):
                    columns = [col.name for col in sr.manifest.schema.columns]
                rows = sr.result.data_array

                if columns and rows:
                    # Format numbers nicely
                    def format_cell(val, col_name):
                        if val is None:
                            return ""
                        try:
                            # Check if it looks like a large number (currency)
                            if 'spend' in col_name.lower() or 'amount' in col_name.lower() or 'total' in col_name.lower():
                                num = float(val)
                                if num >= 1_000_000:
                                    return f"${num/1_000_000:,.2f}M"
                                elif num >= 1_000:
                                    return f"${num:,.0f}"
                                return f"${num:,.2f}"
                        except (ValueError, TypeError):
                            pass
                        return str(val)

                    results_table = dbc.Table([
                        html.Thead(html.Tr([
                            html.Th(col.replace('_', ' ').title(), style={"whiteSpace": "nowrap"})
                            for col in columns
                        ]), style={"backgroundColor": "#f1f5f9"}),
                        html.Tbody([
                            html.Tr([
                                html.Td(format_cell(cell, columns[i] if i < len(columns) else ""),
                                       style={"whiteSpace": "nowrap"})
                                for i, cell in enumerate(row)
                            ])
                            for row in rows[:100]  # Limit to 100 rows
                        ])
                    ], striped=True, hover=True, responsive=True, size="sm",
                       style={"fontSize": "0.85rem"})
                    status = f"{len(rows)} rows"

        if results_table is None and sql_query:
            # Query was generated but results not available via API
            results_table = html.Div([
                html.Div([
                    html.I(className="fas fa-check-circle me-2", style={"color": COLOR_SUCCESS}),
                    html.Strong("Query Generated Successfully")
                ], className="mb-2"),
                html.P("The query has been executed. See the response in the conversation for results.",
                       className="text-muted mb-0", style={"fontSize": "0.9rem"})
            ], style={"padding": "1rem", "backgroundColor": "#f0fdf4", "borderRadius": "8px"})
            status = "Complete"

        return new_history, sql_display, results_table, status, conv_state, ""

    except Exception as e:
        # Show error in chat
        error_message = html.Div([
            html.Div([
                html.I(className="fas fa-exclamation-triangle me-2", style={"color": COLOR_DANGER}),
                html.Strong("Error"),
            ], className="mb-2"),
            html.P(f"Unable to process question: {str(e)}",
                   className="mb-0", style={"color": COLOR_DANGER}),
        ], style={
            "backgroundColor": "#fef2f2",
            "padding": "1rem",
            "borderRadius": "8px",
            "border": "1px solid #fecaca",
            "marginBottom": "1rem"
        })

        if isinstance(chat_history, list):
            new_history = chat_history + [error_message]
        else:
            new_history = [chat_history, error_message]

        return new_history, None, None, "Error", conv_state, ""


# ==================== AI ASSISTANT VISUALIZATION HELPERS ====================

def extract_sql_from_response(text):
    """Extract SQL query from MAS response text.

    MAS/Genie responses often include SQL in markdown code blocks.
    Returns the SQL query if found, None otherwise.
    """
    if not text:
        return None

    # Try to find SQL in markdown code blocks (```sql ... ``` or ``` ... ```)
    sql_block_pattern = r'```(?:sql)?\s*(SELECT[\s\S]*?)```'
    matches = re.findall(sql_block_pattern, text, re.IGNORECASE)
    if matches:
        return matches[0].strip()

    # Try to find inline SQL (starts with SELECT)
    select_pattern = r'\b(SELECT\s+[\s\S]*?(?:FROM[\s\S]*?)?(?:;|$))'
    matches = re.findall(select_pattern, text, re.IGNORECASE)
    if matches:
        # Take the longest match (most complete query)
        return max(matches, key=len).strip().rstrip(';')

    return None


def execute_analytics_sql(sql_query, warehouse_id):
    """Execute SQL query using Databricks SQL Statement API.

    Returns a tuple of (columns, rows) or (None, None) on error.
    """
    import requests
    from databricks.sdk import WorkspaceClient

    try:
        w = WorkspaceClient()
        workspace_host = w.config.host.rstrip("/")
        auth_headers = w.config.authenticate()

        # Use the SQL Statement Execution API
        statement_url = f"{workspace_host}/api/2.0/sql/statements"

        payload = {
            "warehouse_id": warehouse_id,
            "statement": sql_query,
            "wait_timeout": "30s"
        }

        response = requests.post(
            statement_url,
            json=payload,
            headers={**auth_headers, "Content-Type": "application/json"},
            timeout=35
        )

        if response.status_code != 200:
            return None, None

        result = response.json()

        # Check if statement succeeded
        if result.get("status", {}).get("state") != "SUCCEEDED":
            return None, None

        # Extract columns and data
        manifest = result.get("manifest", {})
        columns = [col.get("name") for col in manifest.get("schema", {}).get("columns", [])]
        data = result.get("result", {}).get("data_array", [])

        if columns and data:
            return columns, data

        return None, None

    except Exception:
        return None, None


def create_visualization_from_data(columns, rows, question):
    """Create an appropriate visualization based on the data and question.

    Returns a dcc.Graph component with a Plotly chart, or None if visualization isn't appropriate.
    """
    if not columns or not rows or len(rows) == 0:
        return None

    # Convert to pandas DataFrame for easier manipulation
    df = pd.DataFrame(rows, columns=columns)

    # Detect chart type based on columns and question
    question_lower = question.lower() if question else ""

    # Find numeric and categorical columns
    numeric_cols = []
    categorical_cols = []

    for col in columns:
        # Check if the column appears to be numeric
        try:
            sample_values = [r[columns.index(col)] for r in rows[:5] if r[columns.index(col)] is not None]
            if sample_values and all(isinstance(v, (int, float)) or (isinstance(v, str) and v.replace('.', '').replace('-', '').isdigit()) for v in sample_values):
                numeric_cols.append(col)
            else:
                categorical_cols.append(col)
        except (ValueError, IndexError):
            categorical_cols.append(col)

    # Convert numeric columns
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # Limit to first 20 rows for readability
    df = df.head(20)

    # Determine chart type
    if len(categorical_cols) >= 1 and len(numeric_cols) >= 1:
        cat_col = categorical_cols[0]
        num_col = numeric_cols[0]

        # Choose between bar and pie based on question/data
        if "by" in question_lower or "category" in question_lower or "breakdown" in question_lower:
            # Bar chart for "by category" type questions
            fig = px.bar(
                df,
                x=cat_col,
                y=num_col,
                title="",
                color=cat_col,
                color_discrete_sequence=px.colors.qualitative.Set2
            )
            fig.update_layout(
                showlegend=False,
                margin=dict(l=20, r=20, t=30, b=40),
                xaxis_title="",
                yaxis_title=num_col.replace("_", " ").title(),
                height=300,
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)"
            )
            fig.update_xaxes(tickangle=-45)
            # Format y-axis for currency if applicable
            if any(kw in num_col.lower() for kw in ['spend', 'amount', 'total', 'revenue', 'cost']):
                fig.update_yaxes(tickformat="$,.0f")

        elif "top" in question_lower or "rank" in question_lower:
            # Horizontal bar for "top N" questions
            fig = px.bar(
                df,
                y=cat_col,
                x=num_col,
                orientation='h',
                title="",
                color=num_col,
                color_continuous_scale="Blues"
            )
            fig.update_layout(
                showlegend=False,
                margin=dict(l=20, r=20, t=30, b=40),
                xaxis_title=num_col.replace("_", " ").title(),
                yaxis_title="",
                height=300,
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)"
            )
            if any(kw in num_col.lower() for kw in ['spend', 'amount', 'total', 'revenue', 'cost']):
                fig.update_xaxes(tickformat="$,.0f")

        else:
            # Default to bar chart
            fig = px.bar(
                df,
                x=cat_col,
                y=num_col,
                title="",
                color=cat_col,
                color_discrete_sequence=px.colors.qualitative.Set2
            )
            fig.update_layout(
                showlegend=False,
                margin=dict(l=20, r=20, t=30, b=40),
                height=300,
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)"
            )
            fig.update_xaxes(tickangle=-45)

        return dcc.Graph(figure=fig, config={"displayModeBar": False})

    return None


def create_data_table_from_results(columns, rows):
    """Create a nicely formatted data table from query results.

    Returns a dbc.Table component.
    """
    if not columns or not rows:
        return None

    def format_cell(val, col_name):
        if val is None:
            return ""
        try:
            # Format currency-like columns
            if any(kw in col_name.lower() for kw in ['spend', 'amount', 'total', 'revenue', 'cost', 'price']):
                num = float(val)
                if num >= 1_000_000:
                    return f"${num/1_000_000:,.2f}M"
                elif num >= 1_000:
                    return f"${num:,.0f}"
                return f"${num:,.2f}"
            # Format percentage columns
            elif 'percent' in col_name.lower() or 'rate' in col_name.lower():
                num = float(val)
                return f"{num:.1f}%"
            # Format count columns
            elif any(kw in col_name.lower() for kw in ['count', 'number', 'qty', 'quantity']):
                num = int(float(val))
                return f"{num:,}"
        except (ValueError, TypeError):
            pass
        return str(val)

    # Limit to 50 rows for display
    display_rows = rows[:50]

    return dbc.Table([
        html.Thead(html.Tr([
            html.Th(col.replace('_', ' ').title(), style={"whiteSpace": "nowrap", "fontSize": "0.85rem"})
            for col in columns
        ]), style={"backgroundColor": "#f1f5f9"}),
        html.Tbody([
            html.Tr([
                html.Td(format_cell(cell, columns[i] if i < len(columns) else ""),
                       style={"whiteSpace": "nowrap", "fontSize": "0.85rem"})
                for i, cell in enumerate(row)
            ])
            for row in display_rows
        ])
    ], striped=True, hover=True, responsive=True, size="sm",
       style={"marginTop": "0.5rem", "marginBottom": "0"})


# ==================== AI ASSISTANT STREAMING ====================

def stream_mas_request(request_id: str, question: str):
    """
    Stream a request to the MAS endpoint in a background thread.
    Updates _mas_request_status with real-time progress.

    Status flow: "connecting" -> "routing" -> "querying_agent" -> "generating" -> "complete"
    """
    import requests
    from databricks.sdk import WorkspaceClient

    global _mas_request_status

    try:
        _mas_request_status[request_id] = {
            "status": "connecting",
            "agent": None,
            "response": "",
            "complete": False,
            "error": None,
            "question": question
        }

        w = WorkspaceClient()
        workspace_host = w.config.host.rstrip("/")
        auth_headers = w.config.authenticate()
        mas_endpoint = Config.MAS_ENDPOINT_NAME

        agent_url = f"{workspace_host}/serving-endpoints/{mas_endpoint}/invocations"

        headers = {
            **auth_headers,
            "Content-Type": "application/json",
            "Accept": "text/event-stream"
        }

        payload = {
            "input": [{"role": "user", "content": question}],
            "stream": True
        }

        _mas_request_status[request_id]["status"] = "routing"

        # Stream the response
        response = requests.post(
            agent_url,
            json=payload,
            headers=headers,
            stream=True,
            timeout=120
        )

        if response.status_code != 200:
            _mas_request_status[request_id]["error"] = f"HTTP {response.status_code}"
            _mas_request_status[request_id]["complete"] = True
            return

        full_response = ""
        agent_name = "supervisor"
        current_step = 0

        for line in response.iter_lines():
            if not line:
                continue

            line_str = line.decode('utf-8')
            if not line_str.startswith('data: '):
                continue

            try:
                data = json.loads(line_str[6:])  # Remove 'data: ' prefix
                event_type = data.get("type", "")

                # Detect agent being called
                if event_type == "response.output_item.done":
                    item = data.get("item", {})
                    if item.get("type") == "function_call":
                        agent_name = item.get("name", "supervisor")
                        # Clean up agent name
                        if "analytics" in agent_name.lower():
                            agent_name = "analytics"
                        elif "compliance" in agent_name.lower():
                            agent_name = "compliance"
                        elif "risk" in agent_name.lower():
                            agent_name = "risk"
                        _mas_request_status[request_id]["agent"] = agent_name
                        _mas_request_status[request_id]["status"] = "querying_agent"

                # Track step changes
                step = data.get("step", current_step)
                if step > current_step:
                    current_step = step
                    if step == 2:
                        _mas_request_status[request_id]["status"] = "generating"

                # Accumulate response text
                if event_type == "response.output_text.delta":
                    delta = data.get("delta", "")
                    if step == 2:  # Only accumulate final response
                        full_response += delta
                        _mas_request_status[request_id]["response"] = full_response

                # Check for completion
                if event_type == "response.done":
                    break

            except json.JSONDecodeError:
                continue

        _mas_request_status[request_id]["response"] = full_response
        _mas_request_status[request_id]["agent"] = agent_name
        _mas_request_status[request_id]["status"] = "complete"
        _mas_request_status[request_id]["complete"] = True

    except Exception as e:
        _mas_request_status[request_id]["error"] = str(e)
        _mas_request_status[request_id]["complete"] = True


def start_mas_request(question: str) -> str:
    """Start a streaming MAS request in a background thread. Returns request_id."""
    request_id = str(uuid.uuid4())
    thread = threading.Thread(target=stream_mas_request, args=(request_id, question))
    thread.daemon = True
    thread.start()
    return request_id


def get_mas_request_status(request_id: str) -> dict:
    """Get the current status of a MAS request."""
    return _mas_request_status.get(request_id, {"status": "not_found", "complete": True})


def cleanup_mas_request(request_id: str):
    """Clean up a completed request."""
    if request_id in _mas_request_status:
        del _mas_request_status[request_id]


# ==================== AI ASSISTANT (MAS) CALLBACKS ====================

# Sample question click handler
@callback(
    Output("assistant-question-input", "value", allow_duplicate=True),
    Input({"type": "sample-question", "index": ALL}, "n_clicks"),
    prevent_initial_call=True
)
def handle_sample_question_click(n_clicks_list):
    """Populate input with sample question when clicked"""
    from dash import ctx
    if not any(n_clicks_list):
        raise PreventUpdate

    # Sample questions mapping
    sample_questions = {
        0: "What is our total spend by category?",
        1: "Show top 5 suppliers by invoice volume",
        2: "What is the approval threshold for purchases over $100k?",
        3: "Summarize our procurement policy",
        4: "What is the risk score for Advanced Logistics Ltd?",
        5: "Show risk factors for Advanced Materials Industries",
    }

    triggered = ctx.triggered_id
    if triggered and isinstance(triggered, dict):
        index = triggered.get("index")
        return sample_questions.get(index, "")

    raise PreventUpdate


# Status message mapping for real events
ASSISTANT_STATUS_MESSAGES = {
    "connecting": {"text": "Connecting to AI Assistant...", "icon": "fa-plug"},
    "routing": {"text": "Analyzing question...", "icon": "fa-brain"},
    "querying_agent": {"text": "Querying {agent} agent...", "icon": "fa-database"},
    "generating": {"text": "Generating response...", "icon": "fa-pen"},
    "complete": {"text": "Complete", "icon": "fa-check"},
}


@callback(
    Output("assistant-chat-history", "children", allow_duplicate=True),
    Output("assistant-request-store", "data"),
    Output("assistant-status-interval", "disabled"),
    Output("assistant-question-input", "value", allow_duplicate=True),
    Input("assistant-ask-btn", "n_clicks"),
    Input("assistant-question-input", "n_submit"),
    State("assistant-question-input", "value"),
    State("assistant-chat-history", "children"),
    prevent_initial_call=True
)
def start_assistant_request(n_clicks, n_submit, question, chat_history):
    """Start async MAS request and show loading state with real progress"""
    if (not n_clicks and not n_submit) or not question or not question.strip():
        raise PreventUpdate

    # Start the streaming request
    request_id = start_mas_request(question.strip())

    # Add user message to chat
    user_message = html.Div([
        html.Div([
            html.I(className="fas fa-user me-2", style={"color": "#3b82f6"}),
            html.Strong("You"),
        ], className="mb-2"),
        html.P(question, className="mb-0", style={"color": "#1e293b"}),
    ], style={
        "backgroundColor": "#eff6ff",
        "padding": "1rem",
        "borderRadius": "8px",
        "border": "1px solid #bfdbfe",
        "marginBottom": "1rem"
    })

    # Add loading indicator (will be replaced by poll callback)
    loading_message = html.Div([
        html.Div([
            html.I(className="fas fa-robot me-2", style={"color": COLOR_ACCENT}),
            html.Strong("AI Assistant"),
        ], className="mb-2"),
        html.Div([
            html.I(className="fas fa-plug fa-spin me-2", style={"color": "#64748b"}),
            html.Span("Connecting to AI Assistant...", style={"color": "#64748b"})
        ], id="assistant-loading-status"),
    ], id="assistant-loading-message", style={
        "backgroundColor": "white",
        "padding": "1rem",
        "borderRadius": "8px",
        "border": "1px solid #e2e8f0",
        "marginBottom": "1rem"
    })

    # Update chat history
    if isinstance(chat_history, list):
        new_history = chat_history + [user_message, loading_message]
    else:
        new_history = [chat_history, user_message, loading_message]

    # Store request ID and enable polling interval
    request_store = {"request_id": request_id, "pending": True, "question": question}

    return new_history, request_store, False, ""  # False = interval enabled


@callback(
    Output("assistant-chat-history", "children"),
    Output("assistant-response-content", "children"),
    Output("assistant-agent-badge", "children"),
    Output("assistant-conversation-store", "data"),
    Output("assistant-request-store", "data", allow_duplicate=True),
    Output("assistant-status-interval", "disabled", allow_duplicate=True),
    Input("assistant-status-interval", "n_intervals"),
    State("assistant-request-store", "data"),
    State("assistant-chat-history", "children"),
    State("assistant-conversation-store", "data"),
    prevent_initial_call=True
)
def poll_assistant_status(n_intervals, request_store, chat_history, conv_state):
    """Poll for streaming status and update UI with real progress"""
    if not request_store or not request_store.get("pending"):
        raise PreventUpdate

    request_id = request_store.get("request_id")
    if not request_id:
        raise PreventUpdate

    # Get current status
    status = get_mas_request_status(request_id)

    if not status.get("complete"):
        # Still processing - update the loading message with real status
        current_status = status.get("status", "connecting")
        agent = status.get("agent")

        status_info = ASSISTANT_STATUS_MESSAGES.get(current_status, ASSISTANT_STATUS_MESSAGES["connecting"])
        status_text = status_info["text"]
        if agent and "{agent}" in status_text:
            status_text = status_text.format(agent=agent.title())

        # Update the loading message in chat history
        if isinstance(chat_history, list) and len(chat_history) > 0:
            # Replace the last message (loading indicator) with updated status
            loading_message = html.Div([
                html.Div([
                    html.I(className="fas fa-robot me-2", style={"color": COLOR_ACCENT}),
                    html.Strong("AI Assistant"),
                ], className="mb-2"),
                html.Div([
                    html.I(className=f"fas {status_info['icon']} fa-spin me-2", style={"color": "#64748b"}),
                    html.Span(status_text, style={"color": "#64748b"})
                ]),
            ], id="assistant-loading-message", style={
                "backgroundColor": "white",
                "padding": "1rem",
                "borderRadius": "8px",
                "border": "1px solid #e2e8f0",
                "marginBottom": "1rem"
            })
            new_history = chat_history[:-1] + [loading_message]
            return new_history, no_update, no_update, no_update, no_update, no_update

        raise PreventUpdate

    # Request complete - render final response
    cleanup_mas_request(request_id)
    question = request_store.get("question", "")

    # Check for errors
    if status.get("error"):
        error_message = html.Div([
            html.Div([
                html.I(className="fas fa-exclamation-circle me-2", style={"color": "#dc2626"}),
                html.Strong("Error"),
            ], className="mb-2"),
            html.P(f"Error: {status.get('error')}", className="mb-0"),
        ], style={
            "backgroundColor": "#fef2f2",
            "padding": "1rem",
            "borderRadius": "8px",
            "border": "1px solid #fecaca",
            "marginBottom": "1rem"
        })

        if isinstance(chat_history, list) and len(chat_history) > 0:
            new_history = chat_history[:-1] + [error_message]
        else:
            new_history = [error_message]

        return new_history, [], None, conv_state, {"request_id": None, "pending": False}, True

    # Success - build the response message
    response_text = status.get("response", "")
    agent_name = status.get("agent", "supervisor")

    # Use existing visualization and message building logic
    return _build_assistant_response(
        question, response_text, agent_name, chat_history, conv_state
    )


def _build_assistant_response(question, response_text, agent_name, chat_history, conv_state):
    """Build the final assistant response with visualizations"""

    # Agent badge colors
    AGENT_COLORS = {
        "analytics": {"bg": "#fef3c7", "border": "#fcd34d", "text": "#92400e", "icon": "fa-chart-bar"},
        "compliance": {"bg": "#dbeafe", "border": "#93c5fd", "text": "#1e40af", "icon": "fa-book"},
        "risk": {"bg": "#ffedd5", "border": "#fdba74", "text": "#9a3412", "icon": "fa-shield-alt"},
        "supervisor": {"bg": "#f3e8ff", "border": "#c4b5fd", "text": "#6b21a8", "icon": "fa-sitemap"},
    }

    def create_agent_badge(name):
        agent_key = name.lower().replace(" ", "_")
        colors = AGENT_COLORS.get(agent_key, {"bg": "#f1f5f9", "border": "#cbd5e1", "text": "#475569", "icon": "fa-robot"})
        display_name = name.replace("_", " ").title()
        return html.Span([
            html.I(className=f"fas {colors['icon']} me-1"),
            display_name
        ], style={
            "backgroundColor": colors["bg"],
            "border": f"1px solid {colors['border']}",
            "color": colors["text"],
            "padding": "0.25rem 0.5rem",
            "borderRadius": "4px",
            "fontSize": "0.75rem",
            "fontWeight": "600"
        })

    # Parse markdown
    parsed_text = parse_markdown_text(response_text) if response_text else "I've processed your query."
    agent_badge = create_agent_badge(agent_name)

    # Check for SQL visualization (analytics agent)
    visualization_content = None
    data_table_content = None
    extracted_sql = None
    columns = None
    rows = None

    if agent_name.lower() in ["analytics", "analytics_agent"]:
        extracted_sql = extract_sql_from_response(response_text)
        if extracted_sql:
            warehouse_id = Config.WAREHOUSE_ID
            columns, rows = execute_analytics_sql(extracted_sql, warehouse_id)
            if columns and rows:
                visualization_content = create_visualization_from_data(columns, rows, question)
                data_table_content = create_data_table_from_results(columns, rows)

    # Build message content
    message_content = [
        html.Div([
            html.I(className="fas fa-robot me-2", style={"color": COLOR_ACCENT}),
            html.Strong("AI Assistant"),
            html.Span(" via ", style={"color": "#94a3b8", "fontWeight": "normal"}),
            agent_badge,
        ], className="mb-2"),
        html.Div(parsed_text, style={"color": "#475569", "lineHeight": "1.6"}),
    ]

    # Add visualizations if available
    if visualization_content or data_table_content:
        viz_section = []
        if visualization_content:
            viz_section.append(html.Div([visualization_content], style={
                "backgroundColor": "#f8fafc", "borderRadius": "8px", "padding": "1rem",
                "marginTop": "1rem", "border": "1px solid #e2e8f0"
            }))
        if data_table_content:
            viz_section.append(html.Details([
                html.Summary([html.I(className="fas fa-table me-2"),
                             f"View Data Table ({len(rows) if rows else 0} rows)"],
                            style={"cursor": "pointer", "color": "#3b82f6", "fontWeight": "600", "marginTop": "0.75rem"}),
                html.Div([data_table_content], style={"maxHeight": "300px", "overflowY": "auto", "marginTop": "0.5rem"})
            ], className="mt-2"))
        if extracted_sql:
            viz_section.append(html.Details([
                html.Summary([html.I(className="fas fa-code me-2"), "View SQL Query"],
                            style={"cursor": "pointer", "color": "#64748b", "fontWeight": "500", "marginTop": "0.5rem", "fontSize": "0.85rem"}),
                html.Pre(extracted_sql, style={
                    "backgroundColor": "#1e293b", "color": "#e2e8f0", "padding": "0.75rem",
                    "borderRadius": "6px", "fontSize": "0.75rem", "overflowX": "auto",
                    "whiteSpace": "pre-wrap", "marginTop": "0.5rem"
                })
            ]))
        message_content.extend(viz_section)

    assistant_message = html.Div(message_content, style={
        "backgroundColor": "white", "padding": "1rem", "borderRadius": "8px",
        "border": "1px solid #e2e8f0", "marginBottom": "1rem"
    })

    # Update chat history (replace loading message with response)
    if isinstance(chat_history, list) and len(chat_history) > 0:
        new_history = chat_history[:-1] + [assistant_message]
    else:
        new_history = [assistant_message]

    conv_state["last_agent"] = agent_name

    # Return: chat_history, response_content, agent_badge, conv_state, request_store, interval_disabled
    return new_history, [], agent_badge, conv_state, {"request_id": None, "pending": False}, True


# Legacy callback - keeping for fallback but should not be triggered
@callback(
    Output("assistant-chat-history", "children", allow_duplicate=True),
    Output("assistant-response-content", "children", allow_duplicate=True),
    Output("assistant-agent-badge", "children", allow_duplicate=True),
    Output("assistant-conversation-store", "data", allow_duplicate=True),
    Output("assistant-question-input", "value", allow_duplicate=True),
    Input("assistant-ask-btn", "n_clicks"),
    Input("assistant-question-input", "n_submit"),
    State("assistant-question-input", "value"),
    State("assistant-chat-history", "children"),
    State("assistant-conversation-store", "data"),
    State("assistant-request-store", "data"),
    prevent_initial_call=True
)
def handle_assistant_question_legacy(n_clicks, n_submit, question, chat_history, conv_state, request_store):
    """Handle AI Assistant question via Multi-Agent Supervisor - LEGACY, skip when async flow is active"""
    # Always skip - the new streaming flow (start_assistant_request + poll_assistant_status) handles all requests
    # This callback is kept as a fallback but should not be triggered
    raise PreventUpdate

    if (not n_clicks and not n_submit) or not question or not question.strip():
        raise PreventUpdate

    import os
    import requests
    from databricks.sdk import WorkspaceClient

    # Agent badge colors and styling
    AGENT_COLORS = {
        "analytics": {"bg": "#fef3c7", "border": "#fcd34d", "text": "#92400e", "icon": "fa-chart-bar"},
        "analytics_agent": {"bg": "#fef3c7", "border": "#fcd34d", "text": "#92400e", "icon": "fa-chart-bar"},
        "compliance": {"bg": "#dbeafe", "border": "#93c5fd", "text": "#1e40af", "icon": "fa-book"},
        "compliance_agent": {"bg": "#dbeafe", "border": "#93c5fd", "text": "#1e40af", "icon": "fa-book"},
        "risk": {"bg": "#ffedd5", "border": "#fdba74", "text": "#9a3412", "icon": "fa-shield-alt"},
        "supervisor": {"bg": "#f3e8ff", "border": "#c4b5fd", "text": "#6b21a8", "icon": "fa-sitemap"},
    }

    def create_agent_badge(agent_name):
        # Normalize agent name
        agent_key = agent_name.lower().replace(" ", "_")
        colors = AGENT_COLORS.get(agent_key, {"bg": "#f1f5f9", "border": "#cbd5e1", "text": "#475569", "icon": "fa-robot"})
        display_name = agent_name.replace("_", " ").title()
        return html.Span([
            html.I(className=f"fas {colors['icon']} me-1"),
            display_name
        ], style={
            "backgroundColor": colors["bg"],
            "border": f"1px solid {colors['border']}",
            "color": colors["text"],
            "padding": "0.25rem 0.5rem",
            "borderRadius": "4px",
            "fontSize": "0.75rem",
            "fontWeight": "600"
        })

    try:
        w = WorkspaceClient()

        # Add user message to chat
        user_message = html.Div([
            html.Div([
                html.I(className="fas fa-user me-2", style={"color": "#3b82f6"}),
                html.Strong("You"),
            ], className="mb-2"),
            html.P(question, className="mb-0", style={"color": "#1e293b"}),
        ], style={
            "backgroundColor": "#eff6ff",
            "padding": "1rem",
            "borderRadius": "8px",
            "border": "1px solid #bfdbfe",
            "marginBottom": "1rem"
        })

        sql_query = None
        response_text = ""
        agent_name = "supervisor"

        try:
            # Query the Multi-Agent Supervisor endpoint
            mas_endpoint = Config.MAS_ENDPOINT_NAME

            # Build input for the MAS agent (uses 'input' field, not 'messages')
            mas_payload = {
                "input": [
                    {"role": "user", "content": question}
                ]
            }

            # Call MAS via /invocations path (standard serving endpoint path)
            # Get auth headers from the workspace client's config
            try:
                workspace_host = w.config.host.rstrip("/")

                # Get authentication headers from SDK (works for OAuth, PAT, etc.)
                auth_headers = w.config.authenticate()

                # Build full URL for serving endpoint
                agent_url = f"{workspace_host}/serving-endpoints/{mas_endpoint}/invocations"

                headers = {
                    **auth_headers,
                    "Content-Type": "application/json"
                }

                mas_response = requests.post(
                    agent_url,
                    json=mas_payload,
                    headers=headers,
                    timeout=60
                )

                if mas_response.status_code == 200:
                    mas_result = mas_response.json()
                    mas_response_ok = True
                else:
                    mas_result = None
                    mas_response_ok = False
                    response_text = f"MAS endpoint returned status {mas_response.status_code}: {mas_response.text[:300]}"

            except requests.exceptions.Timeout:
                mas_result = None
                mas_response_ok = False
                response_text = "Request to Multi-Agent Supervisor timed out. Please try again."
            except Exception as sdk_error:
                mas_result = None
                mas_response_ok = False
                response_text = f"Error calling MAS endpoint: {str(sdk_error)}"

            if mas_response_ok and mas_result:

                # Extract response from MAS
                # MAS returns output array with messages from various agents
                if "output" in mas_result and isinstance(mas_result["output"], list):
                    # Find the last assistant message with actual content
                    for output_item in reversed(mas_result["output"]):
                        if output_item.get("type") == "message" and output_item.get("role") == "assistant":
                            content_list = output_item.get("content", [])
                            for content_item in content_list:
                                if content_item.get("type") == "output_text":
                                    text = content_item.get("text", "")
                                    # Skip agent name tags
                                    if not text.startswith("<name>"):
                                        response_text = text
                                        break
                            if response_text:
                                break

                    # Try to find which agent was used from function calls or name tags
                    for output_item in mas_result["output"]:
                        if output_item.get("type") == "function_call":
                            agent_name = output_item.get("name", "supervisor")
                            break
                        elif output_item.get("type") == "message":
                            content_list = output_item.get("content", [])
                            for content_item in content_list:
                                text = content_item.get("text", "")
                                if text.startswith("<name>") and text.endswith("</name>"):
                                    found_agent = text.replace("<name>", "").replace("</name>", "")
                                    if found_agent != "S2P_Supervisor_Agent":
                                        agent_name = found_agent
                                        break

                elif "choices" in mas_result and len(mas_result["choices"]) > 0:
                    # Alternative chat completion format
                    choice = mas_result["choices"][0]
                    message = choice.get("message", {})
                    response_text = message.get("content", "")
                    if "agent_name" in message:
                        agent_name = message["agent_name"]

                elif "content" in mas_result:
                    response_text = mas_result["content"]

                else:
                    # Raw response fallback
                    response_text = str(mas_result)

                if not response_text:
                    response_text = "The supervisor processed your query but returned an empty response."

            conv_state["last_agent"] = agent_name

        except Exception as e:
            error_msg = str(e)
            if "NOT_FOUND" in error_msg or "404" in error_msg:
                response_text = f"Multi-Agent Supervisor endpoint '{mas_endpoint}' not found. Please ensure the endpoint is deployed and running."
            elif "SERVICE_UNAVAILABLE" in error_msg or "503" in error_msg:
                response_text = f"Multi-Agent Supervisor endpoint is not ready. The endpoint may still be provisioning. Please wait a few minutes and try again."
            elif "PERMISSION_DENIED" in error_msg or "401" in error_msg or "403" in error_msg:
                response_text = f"Permission denied when calling Multi-Agent Supervisor. Please check endpoint permissions."
            else:
                response_text = f"Error querying Multi-Agent Supervisor: {error_msg}"

        # Build assistant response message
        parsed_text = parse_markdown_text(response_text) if response_text else "I've processed your query."

        agent_badge = create_agent_badge(agent_name)

        # Check if this is an analytics response - try to extract SQL and create visualizations
        visualization_content = None
        data_table_content = None
        extracted_sql = None
        columns = None
        rows = None

        if agent_name.lower() in ["analytics", "analytics_agent"]:
            # Try to extract SQL from the response
            extracted_sql = extract_sql_from_response(response_text)

            if extracted_sql:
                # Execute the SQL to get results
                warehouse_id = Config.WAREHOUSE_ID
                columns, rows = execute_analytics_sql(extracted_sql, warehouse_id)

                if columns and rows:
                    # Create visualization (chart)
                    visualization_content = create_visualization_from_data(columns, rows, question)

                    # Create data table
                    data_table_content = create_data_table_from_results(columns, rows)

        # Build the assistant message with optional visualizations
        message_content = [
            html.Div([
                html.I(className="fas fa-robot me-2", style={"color": COLOR_ACCENT}),
                html.Strong("AI Assistant"),
                html.Span(" via ", style={"color": "#94a3b8", "fontWeight": "normal"}),
                agent_badge,
            ], className="mb-2"),
            html.Div(parsed_text, style={"color": "#475569", "lineHeight": "1.6"}),
        ]

        # Add visualization if available
        if visualization_content or data_table_content:
            viz_section = []

            if visualization_content:
                viz_section.append(
                    html.Div([
                        visualization_content
                    ], style={
                        "backgroundColor": "#f8fafc",
                        "borderRadius": "8px",
                        "padding": "1rem",
                        "marginTop": "1rem",
                        "border": "1px solid #e2e8f0"
                    })
                )

            if data_table_content:
                viz_section.append(
                    html.Details([
                        html.Summary([
                            html.I(className="fas fa-table me-2"),
                            f"View Data Table ({len(rows) if rows else 0} rows)"
                        ], style={
                            "cursor": "pointer",
                            "color": "#3b82f6",
                            "fontWeight": "600",
                            "marginTop": "0.75rem"
                        }),
                        html.Div([
                            data_table_content
                        ], style={
                            "maxHeight": "300px",
                            "overflowY": "auto",
                            "marginTop": "0.5rem"
                        })
                    ], className="mt-2")
                )

            if extracted_sql:
                viz_section.append(
                    html.Details([
                        html.Summary([
                            html.I(className="fas fa-code me-2"),
                            "View SQL Query"
                        ], style={
                            "cursor": "pointer",
                            "color": "#64748b",
                            "fontWeight": "500",
                            "marginTop": "0.5rem",
                            "fontSize": "0.85rem"
                        }),
                        html.Pre(extracted_sql, style={
                            "backgroundColor": "#1e293b",
                            "color": "#e2e8f0",
                            "padding": "0.75rem",
                            "borderRadius": "6px",
                            "fontSize": "0.75rem",
                            "overflowX": "auto",
                            "whiteSpace": "pre-wrap",
                            "marginTop": "0.5rem"
                        })
                    ])
                )

            message_content.extend(viz_section)

        assistant_message = html.Div(
            message_content,
            style={
                "backgroundColor": "white",
                "padding": "1rem",
                "borderRadius": "8px",
                "border": "1px solid #e2e8f0",
                "marginBottom": "1rem"
            }
        )

        # Update chat history
        if isinstance(chat_history, list):
            new_history = chat_history + [user_message, assistant_message]
        else:
            new_history = [chat_history, user_message, assistant_message]

        # Response content is now integrated directly into the chat message
        # The response_content output is kept for compatibility but not displayed
        response_content = []

        return new_history, response_content, agent_badge, conv_state, ""

    except Exception as e:
        error_message = html.Div([
            html.Div([
                html.I(className="fas fa-exclamation-circle me-2", style={"color": "#dc2626"}),
                html.Strong("Error"),
            ], className="mb-2"),
            html.P(f"Error processing question: {str(e)}", className="mb-0"),
        ], style={
            "backgroundColor": "#fef2f2",
            "padding": "1rem",
            "borderRadius": "8px",
            "border": "1px solid #fecaca",
            "marginBottom": "1rem"
        })

        if isinstance(chat_history, list):
            new_history = chat_history + [error_message]
        else:
            new_history = [chat_history, error_message]

        return new_history, None, None, conv_state, ""


# ==================== SUPPLIER DATA CALLBACKS ====================
@callback(
    Output("existing-supplier-dropdown", "options"),
    Output("supplier-data-store", "data"),
    Input("url", "pathname")
)
def load_supplier_data(pathname):
    """Load supplier data from Unity Catalog for dropdown"""
    if pathname != "/risk":
        raise PreventUpdate

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        # Query supplier data with all metrics needed for risk scoring
        query = f"""
        SELECT
            r.supplier_id,
            r.supplier_name,
            ROUND(r.on_time_delivery_pct, 1) as on_time_delivery_pct,
            ROUND(r.master_quality_score, 1) as quality_score,
            ROUND(r.invoice_accuracy_pct, 1) as invoice_accuracy_pct,
            s.payment_terms,
            r.current_risk_tier
        FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors r
        JOIN {CATALOG_NAME}.{GOLD_SCHEMA}.silver_suppliers s ON r.supplier_id = s.supplier_id
        ORDER BY r.supplier_name
        """

        result = w.statement_execution.execute_statement(
            warehouse_id=Config.WAREHOUSE_ID,
            statement=query,
            wait_timeout="30s"
        )

        if result.result and result.result.data_array:
            suppliers = []
            columns = [col.name for col in result.manifest.schema.columns]
            for row in result.result.data_array:
                supplier = dict(zip(columns, row))
                # Parse payment terms to days
                pt = supplier.get('payment_terms', 'Net 30')
                if 'Net' in str(pt):
                    days = int(''.join(filter(str.isdigit, pt.split('Net')[-1])) or 30)
                else:
                    days = 30
                supplier['payment_terms_days'] = days
                supplier['contract_compliance_pct'] = 95.0  # Default from contracts data
                suppliers.append(supplier)

            options = [
                {"label": f"{s['supplier_id']} - {s['supplier_name']}", "value": s['supplier_id']}
                for s in suppliers
            ]
            # Store as dict keyed by supplier_id
            data_store = {s['supplier_id']: s for s in suppliers}
            return options, data_store
        return [], {}
    except Exception as e:
        print(f"Error loading suppliers: {e}")
        return [], {}


@callback(
    Output("risk-results", "children", allow_duplicate=True),
    Output("ai-explanation-output", "children", allow_duplicate=True),
    Input("risk-restore-trigger", "n_intervals"),
    State("risk-results-store", "data"),
    State("ai-explanation-store", "data"),
    prevent_initial_call=True
)
def restore_risk_results_from_store(n_intervals, risk_store, ai_store):
    """Restore risk results and AI explanation from store when page loads"""
    if n_intervals == 0:
        raise PreventUpdate

    tier_colors = {"Low": COLOR_SUCCESS, "Medium": COLOR_WARNING, "High": COLOR_DANGER}

    def score_single_from_store(name, metrics, border_color):
        """Recreate score card from stored metrics - calls model again for fresh score"""
        try:
            from databricks.sdk import WorkspaceClient
            w = WorkspaceClient()

            response = w.serving_endpoints.query(
                name=MODEL_ENDPOINT,
                dataframe_records=[{
                    "supplier_id": metrics.get("supplier_id", "CUSTOM"),
                    "on_time_delivery_pct": float(metrics["otd"]),
                    "quality_score": float(metrics["quality"]),
                    "invoice_accuracy_pct": float(metrics["invoice_acc"]),
                    "payment_terms_days": int(metrics["payment_terms"]),
                    "contract_compliance_pct": float(metrics["compliance"])
                }]
            )

            pred = response.predictions[0] if response.predictions else {}
            risk_score = pred.get("risk_score", 0)
            risk_tier = pred.get("risk_tier", "Unknown")
            risk_factors = pred.get("risk_factors", [])
            confidence = pred.get("confidence", 0)
            tier_color = tier_colors.get(risk_tier, "#6b7280")

            return dbc.Card([
                dbc.CardHeader(name, style={"fontWeight": "600", "backgroundColor": border_color, "color": "white"}),
                dbc.CardBody([
                    html.Div([
                        html.H1(f"{risk_score:.0f}", className="mb-0",
                                style={"fontSize": "3.5rem", "fontWeight": "700", "color": tier_color}),
                        dbc.Badge(risk_tier, className="mt-2 px-3 py-2",
                                  style={"fontSize": "1rem", "backgroundColor": tier_color}),
                    ], className="text-center mb-3"),
                    html.Div([
                        html.Small("Confidence: ", className="text-muted"),
                        html.Span(f"{confidence:.0%}", className="fw-bold"),
                    ], className="text-center mb-3"),
                    dbc.Table([
                        html.Tbody([
                            html.Tr([html.Td("On-Time Delivery", className="small"),
                                     html.Td(f"{metrics['otd']}%", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Quality Score", className="small"),
                                     html.Td(f"{metrics['quality']}", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Invoice Accuracy", className="small"),
                                     html.Td(f"{metrics['invoice_acc']}%", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Payment Terms", className="small"),
                                     html.Td(f"{metrics['payment_terms']} days", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Contract Compliance", className="small"),
                                     html.Td(f"{metrics['compliance']}%", className="fw-bold text-end small")]),
                        ])
                    ], bordered=True, size="sm", className="mb-3"),
                    html.Small("Risk Factors:", className="text-muted d-block mb-2"),
                    html.Div([
                        dbc.Badge(f, color="secondary", className="me-1 mb-1", style={"fontSize": "0.7rem"})
                        for f in risk_factors[:3]
                    ] if risk_factors else [html.Small("None identified", className="text-muted")]),
                ])
            ], className="h-100", style={"border": f"2px solid {border_color}"})

        except Exception as e:
            return dbc.Card([
                dbc.CardHeader(name, style={"fontWeight": "600", "backgroundColor": border_color, "color": "white"}),
                dbc.CardBody([dbc.Alert(f"Error: {str(e)}", color="danger")])
            ], className="h-100", style={"border": f"2px solid {border_color}"})

    # Default outputs (no stored data)
    risk_result = no_update
    ai_result = no_update

    # Restore risk results if stored
    if risk_store and risk_store.get("custom_metrics"):
        custom_metrics = risk_store["custom_metrics"]
        custom_name = risk_store.get("custom_name", "New Supplier")

        if risk_store.get("existing_metrics"):
            existing_metrics = risk_store["existing_metrics"]
            existing_name = risk_store.get("existing_name", "Existing Supplier")
            risk_result = dbc.Row([
                dbc.Col([
                    score_single_from_store(f"Existing: {existing_name}", existing_metrics, COLOR_INFO)
                ], md=6),
                dbc.Col([
                    score_single_from_store(f"Custom: {custom_name}", custom_metrics, COLOR_WARNING)
                ], md=6),
            ])
        else:
            risk_result = dbc.Row([
                dbc.Col([
                    html.Div([
                        html.I(className="fas fa-info-circle fa-2x text-muted mb-2"),
                        html.P("Select an existing supplier from the dropdown to compare", className="text-muted")
                    ], className="text-center py-4")
                ], md=6),
                dbc.Col([
                    score_single_from_store(f"Custom: {custom_name}", custom_metrics, COLOR_WARNING)
                ], md=6),
            ])

    # Restore AI explanation if stored
    if ai_store and ai_store.get("explanation"):
        explanation = ai_store["explanation"]
        timestamp = ai_store.get("timestamp", "")
        try:
            time_str = datetime.fromisoformat(timestamp).strftime('%I:%M %p') if timestamp else ""
        except:
            time_str = ""

        ai_result = html.Div([
            dbc.Card([
                dbc.CardHeader([
                    html.I(className="fas fa-robot me-2", style={"color": "#8b5cf6"}),
                    html.Strong("AI Risk Analysis & Action Plan"),
                    html.Span([
                        html.I(className="fas fa-clock me-2"),
                        html.Small(f"Generated {time_str}")
                    ], className="ms-auto text-muted") if time_str else None
                ], style={"display": "flex", "alignItems": "center", "backgroundColor": "#f3e8ff"}),
                dbc.CardBody([
                    dcc.Markdown(explanation, style={
                        "whiteSpace": "pre-wrap",
                        "lineHeight": "1.7",
                        "fontSize": "0.95rem"
                    })
                ], style={"maxHeight": "500px", "overflowY": "auto"})
            ], className="shadow-sm", style={"borderLeft": "4px solid #8b5cf6"})
        ])

    return risk_result, ai_result


@callback(
    Output("existing-supplier-metrics", "children"),
    Input("existing-supplier-dropdown", "value"),
    State("supplier-data-store", "data")
)
def display_supplier_metrics(supplier_id, supplier_data):
    """Display selected supplier's metrics"""
    if not supplier_id or not supplier_data:
        return html.P("Select a supplier to view their current metrics",
                      className="text-muted text-center py-4")

    supplier = supplier_data.get(supplier_id, {})
    if not supplier:
        return html.P("Supplier data not found", className="text-muted text-center")

    tier_colors = {"Low": COLOR_SUCCESS, "Medium": COLOR_WARNING, "High": COLOR_DANGER}
    tier = supplier.get('current_risk_tier', 'Medium')

    return html.Div([
        html.H5(supplier.get('supplier_name', ''), className="mb-3 text-center",
                style={"fontWeight": "600"}),
        dbc.Badge(f"{tier} Risk", className="mb-3 px-3 py-2 d-block mx-auto",
                  style={"backgroundColor": tier_colors.get(tier, "#6b7280"), "width": "fit-content"}),
        dbc.Table([
            html.Tbody([
                html.Tr([html.Td("On-Time Delivery", className="text-muted"),
                         html.Td(f"{supplier.get('on_time_delivery_pct', 0)}%", className="fw-bold text-end")]),
                html.Tr([html.Td("Quality Score", className="text-muted"),
                         html.Td(f"{supplier.get('quality_score', 0)}", className="fw-bold text-end")]),
                html.Tr([html.Td("Invoice Accuracy", className="text-muted"),
                         html.Td(f"{supplier.get('invoice_accuracy_pct', 0)}%", className="fw-bold text-end")]),
                html.Tr([html.Td("Payment Terms", className="text-muted"),
                         html.Td(f"{supplier.get('payment_terms', 'N/A')}", className="fw-bold text-end")]),
                html.Tr([html.Td("Contract Compliance", className="text-muted"),
                         html.Td(f"{supplier.get('contract_compliance_pct', 95)}%", className="fw-bold text-end")]),
            ])
        ], bordered=True, size="sm", className="mb-0"),
    ])


# ==================== SLIDER/INPUT SYNC CALLBACKS ====================
@callback(
    Output("risk-otd", "value"),
    Output("risk-otd-input", "value"),
    Input("risk-otd", "value"),
    Input("risk-otd-input", "value"),
    prevent_initial_call=True
)
def sync_otd(slider_val, input_val):
    ctx = dash.callback_context
    trigger_id = ctx.triggered[0]['prop_id'].split('.')[0]
    if trigger_id == "risk-otd":
        return slider_val, slider_val
    return input_val, input_val


@callback(
    Output("risk-quality", "value"),
    Output("risk-quality-input", "value"),
    Input("risk-quality", "value"),
    Input("risk-quality-input", "value"),
    prevent_initial_call=True
)
def sync_quality(slider_val, input_val):
    ctx = dash.callback_context
    trigger_id = ctx.triggered[0]['prop_id'].split('.')[0]
    if trigger_id == "risk-quality":
        return slider_val, slider_val
    return input_val, input_val


@callback(
    Output("risk-invoice-accuracy", "value"),
    Output("risk-invoice-input", "value"),
    Input("risk-invoice-accuracy", "value"),
    Input("risk-invoice-input", "value"),
    prevent_initial_call=True
)
def sync_invoice(slider_val, input_val):
    ctx = dash.callback_context
    trigger_id = ctx.triggered[0]['prop_id'].split('.')[0]
    if trigger_id == "risk-invoice-accuracy":
        return slider_val, slider_val
    return input_val, input_val


@callback(
    Output("risk-payment-terms", "value"),
    Output("risk-payment-input", "value"),
    Input("risk-payment-terms", "value"),
    Input("risk-payment-input", "value"),
    prevent_initial_call=True
)
def sync_payment(slider_val, input_val):
    ctx = dash.callback_context
    trigger_id = ctx.triggered[0]['prop_id'].split('.')[0]
    if trigger_id == "risk-payment-terms":
        return slider_val, slider_val
    return input_val, input_val


@callback(
    Output("risk-compliance", "value"),
    Output("risk-compliance-input", "value"),
    Input("risk-compliance", "value"),
    Input("risk-compliance-input", "value"),
    prevent_initial_call=True
)
def sync_compliance(slider_val, input_val):
    ctx = dash.callback_context
    trigger_id = ctx.triggered[0]['prop_id'].split('.')[0]
    if trigger_id == "risk-compliance":
        return slider_val, slider_val
    return input_val, input_val


@callback(
    Output("risk-results", "children", allow_duplicate=True),
    Output("risk-results-store", "data", allow_duplicate=True),
    Output("ai-explanation-output", "children", allow_duplicate=True),
    Output("ai-explanation-store", "data", allow_duplicate=True),
    Output("existing-supplier-dropdown", "value", allow_duplicate=True),
    Input("reset-risk-btn", "n_clicks"),
    prevent_initial_call=True
)
def reset_risk_analysis(n_clicks):
    """Reset risk analysis - clear results and stores"""
    if not n_clicks:
        raise PreventUpdate

    # Default empty state for results
    default_results = html.Div([
        html.I(className="fas fa-balance-scale fa-3x text-muted mb-3"),
        html.P("Select an existing supplier and click 'Compare Risk Scores' to see side-by-side results",
               className="text-muted text-center")
    ], className="text-center py-4")

    # Clear all: results UI, results store, AI UI, AI store, dropdown selection
    return default_results, None, html.Div(), None, None


@callback(
    Output("risk-results", "children"),
    Output("risk-results-store", "data"),
    Input("score-supplier-btn", "n_clicks"),
    State("existing-supplier-dropdown", "value"),
    State("supplier-data-store", "data"),
    State("risk-supplier-id", "value"),
    State("risk-otd", "value"),
    State("risk-quality", "value"),
    State("risk-invoice-accuracy", "value"),
    State("risk-payment-terms", "value"),
    State("risk-compliance", "value"),
    prevent_initial_call=True
)
def score_supplier_risk(n_clicks, existing_id, supplier_data, custom_name, otd, quality, invoice_acc, payment_terms, compliance):
    """Call the model serving endpoint to compare existing vs custom supplier"""
    if not n_clicks:
        raise PreventUpdate

    tier_colors = {"Low": COLOR_SUCCESS, "Medium": COLOR_WARNING, "High": COLOR_DANGER}

    def score_single(name, metrics, border_color):
        """Score a single supplier and return formatted result card and scores"""
        try:
            from databricks.sdk import WorkspaceClient
            w = WorkspaceClient()

            response = w.serving_endpoints.query(
                name=MODEL_ENDPOINT,
                dataframe_records=[{
                    "supplier_id": metrics.get("supplier_id", "CUSTOM"),
                    "on_time_delivery_pct": float(metrics["otd"]),
                    "quality_score": float(metrics["quality"]),
                    "invoice_accuracy_pct": float(metrics["invoice_acc"]),
                    "payment_terms_days": int(metrics["payment_terms"]),
                    "contract_compliance_pct": float(metrics["compliance"])
                }]
            )

            pred = response.predictions[0] if response.predictions else {}
            risk_score = pred.get("risk_score", 0)
            risk_tier = pred.get("risk_tier", "Unknown")
            risk_factors = pred.get("risk_factors", [])
            confidence = pred.get("confidence", 0)
            tier_color = tier_colors.get(risk_tier, "#6b7280")

            # Store scores for later use
            scores = {
                "risk_score": risk_score,
                "risk_tier": risk_tier,
                "risk_factors": risk_factors,
                "confidence": confidence
            }

            card = dbc.Card([
                dbc.CardHeader(name, style={"fontWeight": "600", "backgroundColor": border_color, "color": "white"}),
                dbc.CardBody([
                    # Score Display
                    html.Div([
                        html.H1(f"{risk_score:.0f}", className="mb-0",
                                style={"fontSize": "3.5rem", "fontWeight": "700", "color": tier_color}),
                        dbc.Badge(risk_tier, className="mt-2 px-3 py-2",
                                  style={"fontSize": "1rem", "backgroundColor": tier_color}),
                    ], className="text-center mb-3"),

                    # Confidence
                    html.Div([
                        html.Small("Confidence: ", className="text-muted"),
                        html.Span(f"{confidence:.0%}", className="fw-bold"),
                    ], className="text-center mb-3"),

                    # Metrics Table
                    dbc.Table([
                        html.Tbody([
                            html.Tr([html.Td("On-Time Delivery", className="small"),
                                     html.Td(f"{metrics['otd']}%", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Quality Score", className="small"),
                                     html.Td(f"{metrics['quality']}", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Invoice Accuracy", className="small"),
                                     html.Td(f"{metrics['invoice_acc']}%", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Payment Terms", className="small"),
                                     html.Td(f"{metrics['payment_terms']} days", className="fw-bold text-end small")]),
                            html.Tr([html.Td("Contract Compliance", className="small"),
                                     html.Td(f"{metrics['compliance']}%", className="fw-bold text-end small")]),
                        ])
                    ], bordered=True, size="sm", className="mb-3"),

                    # Risk Factors
                    html.Small("Risk Factors:", className="text-muted d-block mb-2"),
                    html.Div([
                        dbc.Badge(f, color="secondary", className="me-1 mb-1", style={"fontSize": "0.7rem"})
                        for f in risk_factors[:3]
                    ] if risk_factors else [html.Small("None identified", className="text-muted")]),
                ])
            ], className="h-100", style={"border": f"2px solid {border_color}"})

            return card, scores

        except Exception as e:
            error_card = dbc.Card([
                dbc.CardHeader(name, style={"fontWeight": "600", "backgroundColor": border_color, "color": "white"}),
                dbc.CardBody([
                    dbc.Alert(f"Error: {str(e)}", color="danger")
                ])
            ], className="h-100", style={"border": f"2px solid {border_color}"})
            return error_card, None

    # Build custom scenario metrics
    custom_metrics = {
        "supplier_id": "CUSTOM",
        "otd": otd,
        "quality": quality,
        "invoice_acc": invoice_acc,
        "payment_terms": payment_terms,
        "compliance": compliance
    }

    # Store data for session persistence
    store_data = {
        "custom_name": custom_name or "New Supplier",
        "custom_metrics": custom_metrics,
        "existing_id": existing_id,
        "timestamp": datetime.now().isoformat()
    }

    # Check if existing supplier selected
    if existing_id and supplier_data:
        existing = supplier_data.get(existing_id, {})
        existing_metrics = {
            "supplier_id": existing_id,
            "otd": float(existing.get("on_time_delivery_pct", 85)),
            "quality": float(existing.get("quality_score", 80)),
            "invoice_acc": float(existing.get("invoice_accuracy_pct", 90)),
            "payment_terms": int(existing.get("payment_terms_days", 30)),
            "compliance": float(existing.get("contract_compliance_pct", 95))
        }
        store_data["existing_metrics"] = existing_metrics
        store_data["existing_name"] = existing.get('supplier_name', existing_id)

        # Score both suppliers and capture scores
        existing_card, existing_scores = score_single(f"Existing: {existing.get('supplier_name', existing_id)}", existing_metrics, COLOR_INFO)
        custom_card, custom_scores = score_single(f"Custom: {custom_name or 'New Supplier'}", custom_metrics, COLOR_WARNING)

        # Store the model scores for AI explanation alignment
        store_data["existing_scores"] = existing_scores
        store_data["custom_scores"] = custom_scores

        # Side-by-side comparison
        result_ui = dbc.Row([
            dbc.Col([existing_card], md=6),
            dbc.Col([custom_card], md=6),
        ])
        # Return: UI and store data only (AI explanation has separate callback)
        return result_ui, store_data
    else:
        # Just score custom scenario
        custom_card, custom_scores = score_single(f"Custom: {custom_name or 'New Supplier'}", custom_metrics, COLOR_WARNING)
        store_data["custom_scores"] = custom_scores

        result_ui = dbc.Row([
            dbc.Col([
                html.Div([
                    html.I(className="fas fa-info-circle fa-2x text-muted mb-2"),
                    html.P("Select an existing supplier from the dropdown to compare", className="text-muted")
                ], className="text-center py-4")
            ], md=6),
            dbc.Col([custom_card], md=6),
        ])
        # Return: UI and store data only (AI explanation has separate callback)
        return result_ui, store_data


@callback(
    Output("ai-explanation-output", "children"),
    Output("ai-explanation-store", "data"),
    Input("explain-risk-btn", "n_clicks"),
    State("existing-supplier-dropdown", "value"),
    State("supplier-data-store", "data"),
    State("risk-supplier-id", "value"),
    State("risk-otd", "value"),
    State("risk-quality", "value"),
    State("risk-invoice-accuracy", "value"),
    State("risk-payment-terms", "value"),
    State("risk-compliance", "value"),
    State("risk-results-store", "data"),
    prevent_initial_call=True
)
def explain_risk_with_ai(n_clicks, existing_id, supplier_data, custom_name, otd, quality, invoice_acc, payment_terms, compliance, risk_store):
    """Use Foundation Model API to explain the risk assessment and provide detailed recommendations"""
    if not n_clicks:
        raise PreventUpdate

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        # Get the calculated risk scores from the store
        custom_scores = risk_store.get("custom_scores", {}) if risk_store else {}
        existing_scores = risk_store.get("existing_scores", {}) if risk_store else {}

        custom_risk_score = custom_scores.get("risk_score", "Not calculated")
        custom_risk_tier = custom_scores.get("risk_tier", "Unknown")
        custom_risk_factors = custom_scores.get("risk_factors", [])

        # Build context about the suppliers being compared
        custom_context = f"""
Supplier: {custom_name or 'New Supplier'}
ML MODEL RISK ASSESSMENT: Score = {custom_risk_score}/100, Tier = {custom_risk_tier}
Identified Risk Factors: {', '.join(custom_risk_factors) if custom_risk_factors else 'None'}

Performance Metrics:
- On-Time Delivery: {otd}%
- Quality Score: {quality}/100
- Invoice Accuracy: {invoice_acc}%
- Payment Terms: {payment_terms} days
- Contract Compliance: {compliance}%"""

        existing_context = ""
        if existing_id and supplier_data:
            existing = supplier_data.get(existing_id, {})
            existing_risk_score = existing_scores.get("risk_score", "Not calculated")
            existing_risk_tier = existing_scores.get("risk_tier", "Unknown")
            existing_risk_factors = existing_scores.get("risk_factors", [])

            existing_context = f"""

Comparison Supplier: {existing.get('supplier_name', existing_id)}
ML MODEL RISK ASSESSMENT: Score = {existing_risk_score}/100, Tier = {existing_risk_tier}
Identified Risk Factors: {', '.join(existing_risk_factors) if existing_risk_factors else 'None'}

Performance Metrics:
- On-Time Delivery: {existing.get('on_time_delivery_pct', 'N/A')}%
- Quality Score: {existing.get('quality_score', 'N/A')}/100
- Invoice Accuracy: {existing.get('invoice_accuracy_pct', 'N/A')}%
- Payment Terms: {existing.get('payment_terms_days', 'N/A')} days
- Contract Compliance: {existing.get('contract_compliance_pct', 'N/A')}%"""

        # Enhanced prompt for comprehensive analysis - aligned with model scores
        prompt = f"""You are a senior procurement risk analyst. Our ML risk scoring model has already evaluated the suppliers below. Your job is to EXPLAIN and ELABORATE on the model's assessment, NOT to contradict it.

IMPORTANT: The ML model has calculated risk scores. A score of 0-33 = Low risk, 34-66 = Medium risk, 67-100 = High risk. Your analysis MUST align with these calculated scores and tiers.

{custom_context}{existing_context}

INDUSTRY BENCHMARKS FOR CONTEXT:
- On-Time Delivery: >95% (excellent), 90-95% (acceptable), <90% (concern)
- Quality Score: >85 (excellent), 75-85 (acceptable), <75 (concern)
- Invoice Accuracy: >95% (excellent), 90-95% (acceptable), <90% (concern)
- Payment Terms: <30 days (aggressive), 30-60 days (standard), >60 days (extended risk)
- Contract Compliance: >90% (excellent), 80-90% (acceptable), <80% (concern)

Provide your analysis in the following format:

**EXECUTIVE SUMMARY**
Start by stating the ML model's risk assessment (score and tier), then explain WHY this classification is appropriate based on the metrics. 2-3 sentences.

**RISK ANALYSIS BY CATEGORY**

1. **Operational Risk (Delivery & Quality)**: Analyze OTD and Quality metrics in context of the {custom_risk_tier} risk classification. Explain business impact.

2. **Financial Risk (Invoice & Payment)**: Analyze Invoice Accuracy and Payment Terms. Discuss cash flow and dispute implications.

3. **Compliance Risk**: Analyze Contract Compliance. Discuss regulatory and contractual exposure.

**90-DAY ACTION PLAN**

Based on the {custom_risk_tier} risk classification, provide 3-4 specific, prioritized actions:

1. [Immediate - Week 1-2]:
2. [Short-term - Week 3-4]:
3. [Medium-term - Month 2-3]:

**RECOMMENDATION**
Based on the {custom_risk_tier} ({custom_risk_score}/100) risk score, state whether to proceed, proceed with conditions, or reconsider this supplier relationship."""

        prompt_escaped = prompt.replace("'", "''")
        query = f"""SELECT ai_query('databricks-meta-llama-3-3-70b-instruct', '{prompt_escaped}') AS explanation"""

        result = w.statement_execution.execute_statement(
            warehouse_id=Config.WAREHOUSE_ID,
            statement=query,
            wait_timeout="50s"
        )

        if result.result and result.result.data_array:
            explanation = result.result.data_array[0][0]
        else:
            explanation = "Unable to generate explanation"

        # Parse and format the explanation with proper styling
        formatted_output = html.Div([
            dbc.Card([
                dbc.CardHeader([
                    html.I(className="fas fa-robot me-2", style={"color": "#8b5cf6"}),
                    html.Strong("AI Risk Analysis & Action Plan"),
                    html.Span([
                        html.I(className="fas fa-clock me-2"),
                        html.Small(f"Generated {datetime.now().strftime('%I:%M %p')}")
                    ], className="ms-auto text-muted"),
                    dbc.Button([
                        html.I(className="fas fa-download me-2"),
                        "Download"
                    ], id="download-report-btn", color="light", size="sm", className="ms-3",
                       style={"borderColor": "#8b5cf6", "color": "#8b5cf6"})
                ], style={"display": "flex", "alignItems": "center", "backgroundColor": "#f3e8ff"}),
                dbc.CardBody([
                    dcc.Markdown(explanation, style={
                        "whiteSpace": "pre-wrap",
                        "lineHeight": "1.7",
                        "fontSize": "0.95rem"
                    })
                ], style={"maxHeight": "500px", "overflowY": "auto"})
            ], className="shadow-sm", style={"borderLeft": "4px solid #8b5cf6"})
        ])

        # Store the explanation for session persistence
        store_data = {
            "explanation": explanation,
            "timestamp": datetime.now().isoformat(),
            "supplier": custom_name or "New Supplier"
        }

        return formatted_output, store_data

    except Exception as e:
        error_output = dbc.Alert([
            html.I(className="fas fa-exclamation-triangle me-2"),
            f"Could not generate explanation: {str(e)}"
        ], color="warning")
        return error_output, None


@callback(Output("architecture-node-details", "children"), Input("architecture-graph", "tapNodeData"))
def display_node_details(data):
    if not data:
        return html.P("Click on a component to view details and open in Databricks",
                      className="text-muted text-center")

    node_id = data.get('id')
    node_label = data.get('label', '').replace('\n', ' ')

    details = {
        "sources": {
            "title": "Source Systems (Oracle ERP + SAP)",
            "description": "Enterprise source systems providing S2P transactional data including purchase orders, invoices, goods receipts, and supplier master data.",
            "details": [
                "Oracle ERP: Financial transactions, AP/AR data",
                "SAP: Procurement workflows, vendor management",
                "Data extracted via synthetic simulation for demo"
            ],
            "link": None
        },
        "volumes": {
            "title": "Unity Catalog Volumes",
            "description": f"Cloud storage managed by Unity Catalog for raw data ingestion. Files land here before pipeline processing.",
            "details": [
                "Raw JSON/CSV files from source extracts",
                "Parquet files for efficient processing",
                f"Location: /Volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/raw_data/"
            ],
            "link": f"{WORKSPACE_URL}/explore/data/volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/raw_data"
        },
        "pdfs": {
            "title": "Supplier Documents Volume",
            "description": "Unity Catalog Volume storing supplier compliance PDFs uploaded through the app for AI-powered analysis.",
            "details": [
                "ISO certificates, audit reports, safety certs",
                "Uploaded via Compliance Intelligence page",
                f"Location: /Volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/supplier_documents/"
            ],
            "link": f"{WORKSPACE_URL}/explore/data/volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/supplier_documents"
        },
        "pipeline": {
            "title": "Lakeflow Spark Declarative Pipeline",
            "description": f"Serverless ETL pipeline (ID: {PIPELINE_ID}) implementing medallion architecture with automated data quality checks.",
            "details": [
                "Bronze: Raw ingestion with Auto Loader streaming",
                "Silver: Data cleansing, validation, deduplication",
                "Gold: Aggregated analytics tables for reporting"
            ],
            "link": f"{WORKSPACE_URL}/pipelines/{PIPELINE_ID}"
        },
        "uc": {
            "title": "Unity Catalog",
            "description": f"Centralized data governance for the {CATALOG_NAME} catalog with fine-grained access control and data lineage.",
            "details": [
                f"Catalog: {CATALOG_NAME}",
                f"Schemas: {BRONZE_SCHEMA}, {SILVER_SCHEMA}, {GOLD_SCHEMA}, {OPERATIONAL_SCHEMA}",
                "Tables: suppliers, contracts, POs, invoices, payments"
            ],
            "link": f"{WORKSPACE_URL}/explore/data/{CATALOG_NAME}"
        },
        "genie": {
            "title": "Genie Space - S2P Analytics Assistant",
            "description": "AI-powered natural language interface for querying S2P data. Ask questions in plain English and get instant SQL-backed answers.",
            "details": [
                "\"Show me top suppliers by spend\"",
                "\"Which invoices have price variances?\"",
                "\"What's our on-time delivery rate?\""
            ],
            "link": f"{WORKSPACE_URL}/genie/rooms/{GENIE_SPACE_ID}"
        },
        "model": {
            "title": "Model Serving - Supplier Risk Scorer",
            "description": f"Real-time ML inference endpoint ({MODEL_ENDPOINT}) for predicting supplier risk scores based on performance metrics.",
            "details": [
                "Input: delivery %, quality score, invoice accuracy, payment terms, compliance",
                "Output: risk_score (0-100), risk_tier (Low/Medium/High), risk_factors",
                "Registered model: {Config.get_model_registered_name()}"
            ],
            "link": f"{WORKSPACE_URL}/ml/endpoints/{MODEL_ENDPOINT}"
        },
        "docai": {
            "title": "Document Intelligence (ai_parse_document)",
            "description": "AI-powered document parsing using Databricks Foundation Models to extract structured data from compliance PDFs.",
            "details": [
                "Uses ai_parse_document() for PDF text extraction",
                "Uses ai_query() with Claude for field extraction",
                "Extracts: cert type, dates, supplier, findings",
                "Query history tracked in app_query_history view"
            ],
            "link": f"{WORKSPACE_URL}/explore/data/{CATALOG_NAME}/{GOLD_SCHEMA}/app_query_history"
        },
        "lakebase": {
            "title": "Lakebase PostgreSQL Database",
            "description": f"Managed PostgreSQL (project: {LAKEBASE_PROJECT}) for operational data requiring low-latency reads/writes.",
            "details": [
                "Schema: s2p_operations",
                "Tables: pending_approvals, risk_overrides, match_exceptions, audit_log",
                "OAuth authentication with auto-refresh tokens"
            ],
            "link": f"{WORKSPACE_URL}/lakebase/projects/{LAKEBASE_PROJECT_ID}/branches/{LAKEBASE_BRANCH_ID}/tables"
        },
        "dashboard": {
            "title": "AI/BI Dashboard - S2P Spend Analytics",
            "description": "Interactive Databricks dashboard with embedded visualizations for spend analysis, supplier performance, and operational KPIs.",
            "details": [
                "Spend by category and region breakdown",
                "Supplier performance scorecards",
                "Invoice processing metrics"
            ],
            "link": f"{WORKSPACE_URL}/sql/dashboardsv3/{DASHBOARD_ID}"
        },
        "app": {
            "title": "S2P Control Tower (This App)",
            "description": "Databricks App providing operational workflows for payment approvals, exception handling, and audit compliance.",
            "details": [
                "Payment approval queue with Lakebase backend",
                "3-way match exception resolution",
                "Full audit trail for compliance"
            ],
            "link": f"{WORKSPACE_URL}/apps/{APP_NAME}"
        },
    }

    info = details.get(node_id, {
        "title": node_label,
        "description": "Component of the S2P architecture.",
        "details": [],
        "link": None
    })

    card_content = [
        html.H5(info["title"], className="card-title", style={"color": COLOR_DARK}),
        html.P(info["description"], className="card-text"),
    ]

    if info["details"]:
        card_content.append(html.Ul([html.Li(d) for d in info["details"]], className="small text-muted"))

    if info["link"]:
        card_content.append(
            html.A(dbc.Button([html.I(className="fas fa-external-link-alt me-2"), "Open in Databricks"],
                              color="primary", size="sm"),
                   href=info["link"], target="_blank")
        )
    else:
        card_content.append(html.Small("(No direct Databricks link available)", className="text-muted"))

    return dbc.Card(dbc.CardBody(card_content), className="shadow-sm", style={"border": f"2px solid {COLOR_DARK}"})


# ==================== SCENARIO CHANGE CONFIRMATION ====================
# These callbacks handle the confirmation dialog when user modifies custom scenario
# inputs after an AI summary has been generated

@callback(
    Output("scenario-change-modal", "is_open"),
    Output("pending-scenario-change", "data"),
    Output("previous-scenario-values", "data"),
    Input("risk-otd", "value"),
    Input("risk-quality", "value"),
    Input("risk-invoice-accuracy", "value"),
    Input("risk-payment-terms", "value"),
    Input("risk-compliance", "value"),
    Input("risk-supplier-id", "value"),
    Input("scenario-change-confirm", "n_clicks"),
    Input("scenario-change-cancel", "n_clicks"),
    State("ai-explanation-store", "data"),
    State("scenario-change-modal", "is_open"),
    State("pending-scenario-change", "data"),
    State("previous-scenario-values", "data"),
    prevent_initial_call=True
)
def handle_scenario_change_confirmation(
    otd, quality, invoice_acc, payment_terms, compliance, supplier_id,
    confirm_clicks, cancel_clicks, ai_store, modal_open, pending, previous
):
    """Handle confirmation when user modifies inputs after AI summary exists"""
    ctx = callback_context
    if not ctx.triggered:
        raise PreventUpdate

    triggered_id = ctx.triggered[0]["prop_id"].split(".")[0]

    # If confirm or cancel button clicked, close modal
    if triggered_id == "scenario-change-confirm":
        # User confirmed - modal closes, pending values become active
        # The AI explanation will be cleared by another callback
        return False, None, None

    if triggered_id == "scenario-change-cancel":
        # User cancelled - restore previous values
        # Note: We can't directly set input values from here, so we'll just close modal
        # The inputs will keep their current values (which is the user's change)
        # We rely on the restore callback to handle this
        return False, "restore", previous

    # Input changed - check if we need to show confirmation
    current_values = {
        "otd": otd,
        "quality": quality,
        "invoice_acc": invoice_acc,
        "payment_terms": payment_terms,
        "compliance": compliance,
        "supplier_id": supplier_id
    }

    # If AI explanation exists and modal is not already open
    if ai_store and not modal_open:
        # Store current (new) values as pending and previous for restore
        if previous is None:
            # First change after AI summary - previous is what we need to store
            # But we don't have previous values here, so use current as a fallback
            pass

        return True, current_values, previous if previous else current_values

    # No AI explanation or modal already open - no action needed
    return modal_open, pending, previous if previous else current_values


@callback(
    Output("ai-explanation-output", "children", allow_duplicate=True),
    Output("ai-explanation-store", "data", allow_duplicate=True),
    Input("scenario-change-confirm", "n_clicks"),
    prevent_initial_call=True
)
def clear_ai_on_confirm(n_clicks):
    """Clear AI explanation when user confirms scenario change"""
    if not n_clicks:
        raise PreventUpdate

    # Clear the AI explanation
    return html.Div([
        dbc.Alert([
            html.I(className="fas fa-info-circle me-2"),
            "Scenario modified. Click 'Explain Risk with AI' to generate a new analysis."
        ], color="info", className="mt-3")
    ]), None


@callback(
    Output("risk-otd", "value", allow_duplicate=True),
    Output("risk-quality", "value", allow_duplicate=True),
    Output("risk-invoice-accuracy", "value", allow_duplicate=True),
    Output("risk-payment-terms", "value", allow_duplicate=True),
    Output("risk-compliance", "value", allow_duplicate=True),
    Output("risk-supplier-id", "value", allow_duplicate=True),
    Input("pending-scenario-change", "data"),
    State("previous-scenario-values", "data"),
    prevent_initial_call=True
)
def restore_values_on_cancel(pending, previous):
    """Restore previous values when user cancels scenario change"""
    if pending != "restore" or not previous:
        raise PreventUpdate

    return (
        previous.get("otd", 85),
        previous.get("quality", 78),
        previous.get("invoice_acc", 92),
        previous.get("payment_terms", 60),
        previous.get("compliance", 88),
        previous.get("supplier_id", "New Supplier")
    )


# Store previous values when AI explanation is generated successfully
@callback(
    Output("previous-scenario-values", "data", allow_duplicate=True),
    Input("ai-explanation-store", "data"),
    State("risk-otd", "value"),
    State("risk-quality", "value"),
    State("risk-invoice-accuracy", "value"),
    State("risk-payment-terms", "value"),
    State("risk-compliance", "value"),
    State("risk-supplier-id", "value"),
    prevent_initial_call=True
)
def store_values_on_ai_generation(ai_store, otd, quality, invoice_acc, payment_terms, compliance, supplier_id):
    """Store current values when AI explanation is successfully generated"""
    if not ai_store:
        raise PreventUpdate

    return {
        "otd": otd,
        "quality": quality,
        "invoice_acc": invoice_acc,
        "payment_terms": payment_terms,
        "compliance": compliance,
        "supplier_id": supplier_id
    }


# ============================================================================
# AI REPORT DOWNLOAD CALLBACK
# ============================================================================
@callback(
    Output("download-ai-report", "data"),
    Input("download-report-btn", "n_clicks"),
    State("ai-explanation-store", "data"),
    prevent_initial_call=True
)
def download_ai_report(n_clicks, ai_store):
    """Download the AI risk analysis report as a text file"""
    if not n_clicks or not ai_store:
        raise PreventUpdate

    explanation = ai_store.get("explanation", "No report available")
    supplier = ai_store.get("supplier", "Unknown")
    timestamp = ai_store.get("timestamp", "")

    # Format the report content
    content = f"""AI Risk Analysis Report
{'='*60}
Supplier: {supplier}
Generated: {timestamp}
{'='*60}

{explanation}

{'='*60}
Report generated by S2P Supplier Risk Intelligence Platform
"""

    # Create safe filename
    safe_supplier = supplier.replace(' ', '_').replace('/', '-').replace('\\', '-')
    filename = f"risk_analysis_{safe_supplier}.txt"

    return dcc.send_string(content, filename)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
