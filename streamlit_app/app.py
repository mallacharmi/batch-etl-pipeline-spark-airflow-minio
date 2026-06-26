"""
app.py
------
Streamlit dashboard that connects to the PostgreSQL data warehouse and
visualizes the Gold-layer daily_business_metrics table produced by the
ETL pipeline.

Credentials are pulled exclusively from environment variables (set via
docker-compose / .env) — never hardcoded here.
"""

import os
from datetime import date, timedelta

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="ETL Pipeline Dashboard", page_icon="📊", layout="wide")


def get_connection_params():
    return {
        "host": os.environ.get("DB_HOST", "postgres"),
        "port": os.environ.get("DB_PORT", "5432"),
        "dbname": os.environ.get("DB_NAME", "warehouse"),
        "user": os.environ.get("DB_USER", "airflow"),
        "password": os.environ.get("DB_PASSWORD", ""),
    }


@st.cache_data(ttl=300)
def load_metrics() -> pd.DataFrame:
    params = get_connection_params()
    conn = psycopg2.connect(**params)
    try:
        df = pd.read_sql(
            """
            SELECT event_date, event_type, total_events, total_revenue, avg_price
            FROM daily_business_metrics
            ORDER BY event_date ASC;
            """,
            conn,
        )
    finally:
        conn.close()
    df["event_date"] = pd.to_datetime(df["event_date"])
    return df


st.title("📊 Batch ETL Pipeline — Business Metrics Dashboard")
st.caption("Bronze → Silver → Gold → PostgreSQL → Streamlit")

try:
    df = load_metrics()
except Exception as exc:
    st.error(f"Could not connect to the data warehouse: {exc}")
    st.info("Make sure the `postgres` service is running and the ETL DAG has loaded at least one day of data.")
    st.stop()

if df.empty:
    st.warning("No data found yet in `daily_business_metrics`. Trigger the Airflow DAG first.")
    st.stop()

# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------
min_date = df["event_date"].min().date()
max_date = df["event_date"].max().date()
default_start = max(min_date, max_date - timedelta(days=29))

col_f1, col_f2 = st.columns(2)
with col_f1:
    start_date = st.date_input("Start date", value=default_start, min_value=min_date, max_value=max_date)
with col_f2:
    end_date = st.date_input("End date", value=max_date, min_value=min_date, max_value=max_date)

mask = (df["event_date"].dt.date >= start_date) & (df["event_date"].dt.date <= end_date)
filtered = df.loc[mask]

# ---------------------------------------------------------------------------
# KPI row
# ---------------------------------------------------------------------------
total_revenue = filtered["total_revenue"].sum()
total_events = filtered["total_events"].sum()
purchase_events = filtered.loc[filtered["event_type"] == "purchase", "total_events"].sum()

kpi1, kpi2, kpi3 = st.columns(3)
kpi1.metric("Total Revenue", f"${total_revenue:,.2f}")
kpi2.metric("Total Events", f"{int(total_events):,}")
kpi3.metric("Total Purchases", f"{int(purchase_events):,}")

st.divider()

# ---------------------------------------------------------------------------
# Chart 1: Revenue over time (line chart)
# ---------------------------------------------------------------------------
st.subheader("Revenue Trend")
revenue_by_day = filtered.groupby("event_date")["total_revenue"].sum().reset_index()
st.line_chart(revenue_by_day.set_index("event_date")["total_revenue"])

# ---------------------------------------------------------------------------
# Chart 2: Total events over time (line chart)
# ---------------------------------------------------------------------------
st.subheader("Event Volume Trend (last 30 days in range)")
events_by_day = filtered.groupby("event_date")["total_events"].sum().reset_index()
st.line_chart(events_by_day.set_index("event_date")["total_events"])

# ---------------------------------------------------------------------------
# Chart 3: Event type distribution (bar chart)
# ---------------------------------------------------------------------------
st.subheader("Event Type Distribution")
events_by_type = filtered.groupby("event_type")["total_events"].sum().sort_values(ascending=False)
st.bar_chart(events_by_type)

st.divider()
st.subheader("Raw Aggregated Data")
st.dataframe(filtered.sort_values(["event_date", "event_type"], ascending=[False, True]), use_container_width=True)
