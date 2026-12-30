from pathlib import Path
import os

import pandas as pd
import streamlit as st
import plotly.express as px

from dotenv import load_dotenv
from azure.cosmos import CosmosClient


# ============================================================
# 1. APPLICATION CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / ".env"

load_dotenv(ENV_PATH)

DATABASE_NAME = "globalmart"
CONTAINER_NAME = "products"

st.set_page_config(
    page_title="Warehouse IoT Analytics",
    page_icon="📦",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ============================================================
# 2. PROFESSIONAL DASHBOARD STYLING
# ============================================================

st.markdown("""
<style>

    .block-container {
        max-width: 1450px;
        padding-top: 1.8rem;
        padding-bottom: 2rem;
    }

    div[data-testid="stMetric"] {
        background-color: #1B2230;
        border: 1px solid #303B4D;
        padding: 17px;
        border-radius: 10px;
    }

    div[data-testid="stMetricLabel"] {
        color: #AAB7C8;
    }

    div[data-testid="stMetricValue"] {
        color: #F2F5FA;
        font-size: 1.65rem;
    }

    .section-note {
        color: #9AA7B7;
        font-size: 13px;
        margin-top: -8px;
        margin-bottom: 14px;
    }

    .dashboard-footer {
        color: #8793A3;
        font-size: 12px;
        text-align: center;
        padding-top: 10px;
    }

    h1, h2, h3 {
        color: #F2F5FA;
    }

    hr {
        border-color: #303B4D;
    }

</style>
""", unsafe_allow_html=True)


# ============================================================
# 3. COSMOS DB DATA LOADING
# ============================================================

@st.cache_data(ttl=600, show_spinner="Loading warehouse data from Cosmos DB...")

def load_data():

    endpoint = os.getenv("COSMOS_ENDPOINT")
    key = os.getenv("COSMOS_KEY")

    if not endpoint or not key:
        raise ValueError(
            "COSMOS_ENDPOINT or COSMOS_KEY is missing "
            "from the project .env file."
        )

    client = CosmosClient(
        endpoint,
        credential=key
    )

    database = client.get_database_client(
        DATABASE_NAME
    )

    container = database.get_container_client(
        CONTAINER_NAME
    )

    query = "SELECT * FROM c"

    documents = list(
        container.query_items(
            query=query,
            enable_cross_partition_query=True
        )
    )

    if not documents:
        raise ValueError(
            "No documents were returned from Cosmos DB."
        )

    df = pd.DataFrame(documents)

    required_columns = [
        "product_id",
        "category",
        "primary_metric",
        "secondary_metric",
        "summary_context"
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required Cosmos DB fields: {missing_columns}"
        )

    # Convert numerical fields safely.
    df["primary_metric"] = pd.to_numeric(
        df["primary_metric"],
        errors="coerce"
    )

    df["secondary_metric"] = pd.to_numeric(
        df["secondary_metric"],
        errors="coerce"
    )

    # Clean category and product identifiers.
    df["category"] = (
        df["category"]
        .fillna("Unknown")
        .astype(str)
    )

    df["product_id"] = (
        df["product_id"]
        .fillna("Unknown")
        .astype(str)
    )

    # Clean summary context.
    df["summary_context"] = (
        df["summary_context"]
        .fillna("")
        .astype(str)
    )

    # Extract section/location from summary_context
    # when a separate Section_ID field is unavailable.
    extracted_sections = df[
        "summary_context"
    ].str.extract(
        r"\bSection(?:_ID)?\s*:\s*([A-Za-z0-9_-]+)",
        expand=False
    )

    if "Section_ID" in df.columns:

        df["Section_ID"] = (
            df["Section_ID"]
            .fillna(extracted_sections)
            .astype(str)
        )

        df.loc[
            df["Section_ID"].isin(["nan", "None", ""]),
            "Section_ID"
        ] = extracted_sections

    else:

        df["Section_ID"] = extracted_sections

    df["Section_ID"] = df[
        "Section_ID"
    ].fillna("Not recorded")

    return df


# ============================================================
# 4. LOAD DATA AND HANDLE ERRORS
# ============================================================

try:

    df = load_data()

except Exception as error:

    st.error(
        "Unable to retrieve warehouse data from Azure Cosmos DB."
    )

    st.exception(error)

    st.stop()


# ============================================================
# 5. SIDEBAR CATEGORY FILTER
# ============================================================

st.sidebar.title("📦 Dashboard Controls")

st.sidebar.caption(
    "Warehouse operational analysis"
)

warehouse_options = sorted(
    df["category"]
    .dropna()
    .unique()
    .tolist()
)

selected_category = st.sidebar.selectbox(
    "Filter by category (Warehouse)",
    options=["All Categories"] + warehouse_options,
    index=0,
    help=(
        "Select a warehouse category. "
        "For the EVEN track, category represents Warehouse ID."
    )
)

if selected_category == "All Categories":

    filtered_df = df.copy()

else:

    filtered_df = df[
        df["category"] == selected_category
    ].copy()

st.sidebar.divider()

st.sidebar.metric(
    "Records in Selection",
    f"{len(filtered_df):,}"
)

st.sidebar.metric(
    "Warehouses Included",
    filtered_df["category"].nunique()
)

st.sidebar.caption(
    "Source: Azure Cosmos DB"
)

st.sidebar.caption(
    "Cache duration: 10 minutes"
)


# ============================================================
# 6. DASHBOARD HEADER
# ============================================================

st.title("Warehouse IoT Analytics")

st.markdown(
    """
    <p class="section-note">
    Inventory monitoring and order fulfilment performance
    | GlobalMart Warehouse Operations
    </p>
    """,
    unsafe_allow_html=True
)

st.divider()


# ============================================================
# 7. OPERATIONAL OVERVIEW
# ============================================================

st.subheader("Operational Overview")

total_records = len(filtered_df)

unique_products = filtered_df[
    "product_id"
].nunique()

average_stock = filtered_df[
    "primary_metric"
].mean()

average_fulfilment = filtered_df[
    "secondary_metric"
].mean()

k1, k2, k3, k4 = st.columns(4)

k1.metric(
    "Total Records",
    f"{total_records:,}"
)

k2.metric(
    "Unique Products",
    f"{unique_products:,}"
)

k3.metric(
    "Average Stock Level",
    (
        f"{average_stock:.2f} units"
        if pd.notna(average_stock)
        else "N/A"
    )
)

k4.metric(
    "Average Fulfilment Time",
    (
        f"{average_fulfilment:.2f} sec"
        if pd.notna(average_fulfilment)
        else "N/A"
    )
)


# ============================================================
# 8. SECONDARY METRIC: FULFILMENT TIME DISTRIBUTION
# ============================================================

st.divider()

st.subheader("Order Fulfilment Time Analysis")

st.markdown(
    """
    <p class="section-note">
    Distribution of secondary_metric across the selected
    warehouse records. All values are expressed in seconds.
    </p>
    """,
    unsafe_allow_html=True
)

fulfilment = filtered_df[
    "secondary_metric"
].dropna()

if not fulfilment.empty:

    median_time = fulfilment.median()

    p90_time = fulfilment.quantile(0.90)

    maximum_time = fulfilment.max()

    minimum_time = fulfilment.min()

    m1, m2, m3, m4 = st.columns(4)

    m1.metric(
        "Mean",
        f"{fulfilment.mean():.2f} sec"
    )

    m2.metric(
        "Median",
        f"{median_time:.2f} sec"
    )

    m3.metric(
        "90th Percentile",
        f"{p90_time:.2f} sec"
    )

    m4.metric(
        "Maximum",
        f"{maximum_time:.2f} sec"
    )

    histogram = px.histogram(
        x=fulfilment,
        nbins=20,
        labels={
            "x": "Order Fulfilment Time (seconds)",
            "count": "Number of Records"
        },
        title="Distribution of Order Fulfilment Time",
        template="plotly_dark",
        color_discrete_sequence=["#39A0ED"]
    )

    histogram.add_vline(
        x=median_time,
        line_dash="dash",
        line_color="#F5C542",
        annotation_text="Median",
        annotation_position="top"
    )

    histogram.add_vline(
        x=p90_time,
        line_dash="dot",
        line_color="#FF8066",
        annotation_text="P90",
        annotation_position="top right"
    )

    histogram.update_layout(
        height=350,
        margin=dict(
            l=45,
            r=30,
            t=65,
            b=50
        ),
        bargap=0.08,
        showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)"
    )

    histogram.update_xaxes(
        title="Order Fulfilment Time (seconds)",
        gridcolor="#303B4D"
    )

    histogram.update_yaxes(
        title="Number of Records",
        gridcolor="#303B4D"
    )

    st.plotly_chart(
        histogram,
        use_container_width=True
    )

else:

    st.warning(
        "No valid fulfilment-time records available."
    )


# ============================================================
# 9. FULFILMENT PERFORMANCE BY WAREHOUSE
# ============================================================

st.divider()

st.subheader("Fulfilment Performance by Warehouse")

st.markdown(
    """
    <p class="section-note">
    Comparison of median order fulfilment times across
    warehouse categories. Lower values indicate shorter
    typical fulfilment times.
    </p>
    """,
    unsafe_allow_html=True
)

fulfilment_summary = (
    filtered_df
    .dropna(subset=["secondary_metric"])
    .groupby("category", as_index=False)
    .agg(
        Median_Fulfilment=("secondary_metric", "median"),
        Average_Fulfilment=("secondary_metric", "mean"),
        Record_Count=("secondary_metric", "count")
    )
    .sort_values("Median_Fulfilment")
)

if not fulfilment_summary.empty:

    fulfilment_chart = px.bar(
        fulfilment_summary,
        x="category",
        y="Median_Fulfilment",
        text_auto=".1f",
        labels={
            "category": "Warehouse",
            "Median_Fulfilment": "Median Fulfilment Time (seconds)"
        },
        title="Median Fulfilment Time by Warehouse",
        template="plotly_dark",
        color_discrete_sequence=["#36B5A0"]
    )

    fulfilment_chart.update_layout(
        height=300,
        margin=dict(
            l=45,
            r=30,
            t=55,
            b=45
        ),
        showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)"
    )

    fulfilment_chart.update_xaxes(
        title="Warehouse",
        gridcolor="#303B4D"
    )

    fulfilment_chart.update_yaxes(
        title="Median Fulfilment Time (seconds)",
        gridcolor="#303B4D"
    )

    st.plotly_chart(
        fulfilment_chart,
        use_container_width=True
    )

else:

    st.warning(
        "No fulfilment records available for warehouse comparison."
    )


# ============================================================
# 10. WAREHOUSE INVENTORY COMPARISON
# ============================================================

st.divider()

st.subheader("Warehouse Inventory Comparison")

st.markdown(
    """
    <p class="section-note">
    Comparison of average stock levels across warehouse
    categories. Values are expressed in units.
    </p>
    """,
    unsafe_allow_html=True
)

warehouse_summary = (
    filtered_df
    .dropna(subset=["primary_metric"])
    .groupby("category", as_index=False)
    .agg(
        Average_Stock=("primary_metric", "mean"),
        Total_Records=("product_id", "size"),
        Unique_Products=("product_id", "nunique")
    )
    .sort_values("Average_Stock")
)

if not warehouse_summary.empty:

    stock_chart = px.bar(
        warehouse_summary,
        x="Average_Stock",
        y="category",
        orientation="h",
        text_auto=".1f",
        labels={
            "category": "Warehouse",
            "Average_Stock": "Average Stock Level (units)"
        },
        title="Average Inventory Level by Warehouse",
        template="plotly_dark",
        color_discrete_sequence=["#39A0ED"]
    )

    stock_chart.update_traces(
        textposition="outside",
        cliponaxis=False
    )

    stock_chart.update_layout(
        height=300,
        margin=dict(
            l=45,
            r=60,
            t=50,
            b=45
        ),
        showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)"
    )

    stock_chart.update_xaxes(
        title="Average Stock (units)",
        gridcolor="#303B4D"
    )

    stock_chart.update_yaxes(
        title="Warehouse",
        gridcolor="#303B4D"
    )

    st.plotly_chart(
        stock_chart,
        use_container_width=True
    )

    warehouse_table = warehouse_summary.rename(
        columns={
            "category": "Warehouse",
            "Average_Stock": "Average Stock (units)",
            "Total_Records": "Total Records",
            "Unique_Products": "Unique Products"
        }
    )

    warehouse_table["Average Stock (units)"] = (
        warehouse_table["Average Stock (units)"].round(2)
    )

    with st.expander("View detailed warehouse statistics"):

        st.dataframe(
            warehouse_table,
            use_container_width=True,
            hide_index=True
        )

else:

    st.warning(
        "No inventory records available for comparison."
    )


# ============================================================
# 11. TEN LOWEST-STOCK PRODUCTS AND LOCATIONS
# ============================================================

st.divider()

st.subheader("10 Lowest-Stock Products and Locations")

st.markdown(
    """
    <p class="section-note">
    Products with the lowest recorded stock levels.
    Stock quantities are expressed in units.
    </p>
    """,
    unsafe_allow_html=True
)

lowest_stock = (
    filtered_df
    .dropna(subset=["primary_metric"])
    .sort_values(
        by=[
            "primary_metric",
            "product_id"
        ],
        ascending=[
            True,
            True
        ]
    )
    .head(10)
    .copy()
)

if not lowest_stock.empty:

    display_df = lowest_stock[
        [
            "product_id",
            "category",
            "Section_ID",
            "primary_metric",
            "secondary_metric"
        ]
    ].rename(
        columns={
            "product_id": "Product ID",
            "category": "Warehouse",
            "Section_ID": "Section / Location",
            "primary_metric": "Stock Level (units)",
            "secondary_metric": "Fulfilment Time (seconds)"
        }
    )

    display_df["Stock Level (units)"] = (
        display_df["Stock Level (units)"].round(0)
    )

    display_df["Fulfilment Time (seconds)"] = (
        display_df["Fulfilment Time (seconds)"].round(2)
    )

    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True,
        height=390
    )

else:

    st.warning(
        "No valid stock-level records available."
    )


# ============================================================
# 12. DATA QUALITY SUMMARY
# ============================================================

st.divider()

st.subheader("Data Quality Overview")

dq1, dq2, dq3 = st.columns(3)

dq1.metric(
    "Missing Stock Values",
    f"{filtered_df['primary_metric'].isna().sum():,}"
)

dq2.metric(
    "Missing Fulfilment Values",
    f"{filtered_df['secondary_metric'].isna().sum():,}"
)

dq3.metric(
    "Missing Location Values",
    f"{filtered_df['Section_ID'].eq('Not recorded').sum():,}"
)


# ============================================================
# 13. DATA SOURCE AND METHODOLOGY
# ============================================================

with st.expander("Data Source and Analytical Methodology"):

    st.markdown(
        """
        **Data Source**

        - Platform: Azure Cosmos DB for NoSQL
        - Database: `globalmart`
        - Container: `products`

        **Analytical Field Mapping**

        - `category`: Warehouse ID
        - `primary_metric`: Current stock level (units)
        - `secondary_metric`: Order fulfilment time (seconds)
        - `product_id`: Product identifier
        - `summary_context`: Additional warehouse and sensor context

        **Analytical Methods**

        - Mean, median and percentile analysis
        - Order fulfilment time distribution
        - Warehouse fulfilment comparison
        - Average inventory comparison
        - Lowest-stock product ranking

        **Caching**

        - Streamlit `@st.cache_data`
        - Cache time-to-live: 600 seconds
        """
    )

    st.write(
        f"Total documents retrieved: {len(df):,}"
    )

    st.write(
        f"Documents in current selection: {len(filtered_df):,}"
    )


# ============================================================
# 14. DASHBOARD FOOTER
# ============================================================

st.divider()

st.markdown(
    """
    <div class="dashboard-footer">
        GlobalMart | Warehouse IoT Analytics |
        Big Data Analytics Coursework 2
    </div>
    """,
    unsafe_allow_html=True
)
