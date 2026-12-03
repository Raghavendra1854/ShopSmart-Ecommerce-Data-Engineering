
import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path

# ==========================================
# 1. PAGE CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="ShopSmart Analytics",
    page_icon="🛒",
    layout="wide"
)

st.markdown("""
<style>
.stApp {
    background-color: #0b1220;
    color: white;
}
[data-testid="stMetric"] {
    background: #17243a;
    padding: 20px;
    border-radius: 12px;
    border: 1px solid #263b59;
}
[data-testid="stMetricLabel"] {
    color: #a9bdd8;
}
[data-testid="stMetricValue"] {
    color: #ffffff;
}
h1, h2, h3 {
    color: #eaf2ff;
}
</style>
""", unsafe_allow_html=True)

# ==========================================
# 2. FILE LOCATIONS
# ==========================================

DATA_DIR = Path(r"C:\Users\raghvendra\Downloads")

FILES = {
    "sales": "sales_summary.parquet",
    "products": "product_performance.parquet",
    "monthly": "monthly_revenue.parquet",
    "customers": "customer_analysis.parquet",
    "categories": "catagory_sales.parquet"
}

# ==========================================
# 3. LOAD PARQUET DATA
# ==========================================

@st.cache_data
def load_data(filename):
    path = DATA_DIR / filename
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)

data = {}

for key, filename in FILES.items():
    data[key] = load_data(filename)

# ==========================================
# 4. HELPER FUNCTIONS
# ==========================================

def find_column(df, keywords):
    for col in df.columns:
        name = str(col).lower().replace(" ", "_")
        if any(word in name for word in keywords):
            return col
    return None

def metric_value(df, keywords):
    if df.empty:
        return 0

    col = find_column(df, keywords)

    if col is None:
        return 0

    values = pd.to_numeric(df[col], errors="coerce").dropna()

    if values.empty:
        return 0

    return values.sum()

def money(value):
    return f"₹{value:,.2f}"

# ==========================================
# 5. SIDEBAR
# ==========================================

st.sidebar.title("🛒 ShopSmart")
st.sidebar.markdown("---")
st.sidebar.subheader("Dashboard Navigation")

page = st.sidebar.radio(
    "Select Dashboard",
    [
        "Executive Overview",
        "Sales Analysis",
        "Product Performance",
        "Customer Analysis",
        "Data Explorer"
    ]
)

# ==========================================
# 6. HEADER
# ==========================================

st.title("🛒 ShopSmart E-Commerce Analytics")
st.caption("AWS S3 | AWS Glue | PySpark | Parquet | Streamlit")

st.markdown("---")

# ==========================================
# 7. EXECUTIVE OVERVIEW
# ==========================================

if page == "Executive Overview":

    st.subheader("Business Performance Overview")

    sales = data["sales"]

    revenue = metric_value(
        sales, ["revenue", "sales", "amount"]
    )

    orders = metric_value(
        sales, ["total_orders", "order_count", "orders"]
    )

    customers = data["customers"]["customer_id"].nunique()

    

    quantity = metric_value(
        data["categories"],
        ["total_quantity_sold", "quantity_sold", "total_quantity", "quantity"]
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Total Revenue", money(revenue))
    c2.metric("Total Orders", f"{orders:,.0f}")
    c3.metric("Total Customers", f"{customers:,.0f}")
    c4.metric("Quantity Sold", f"{quantity:,.0f}")

    st.markdown("---")

    # Monthly Revenue

    st.subheader("📈 Monthly Revenue Trend")

    monthly = data["monthly"]

    if not monthly.empty:

        date_col = find_column(
            monthly, ["month", "date", "period"]
        )

        rev_col = find_column(
            monthly, ["revenue", "sales", "amount"]
        )

        if date_col and rev_col:
            chart = monthly.copy()
            chart[rev_col] = pd.to_numeric(
                chart[rev_col], errors="coerce"
            )

            fig = px.line(
                chart,
                x=date_col,
                y=rev_col,
                markers=True,
                title="Monthly Revenue",
                template="plotly_dark"
            )

            st.plotly_chart(fig, use_container_width=True)
        else:
            st.warning("Monthly data columns could not be identified.")
            st.dataframe(monthly)

    # Category Revenue

    st.subheader("📊 Category-wise Revenue")

    categories = data["categories"]

    if not categories.empty:

        cat_col = find_column(
            categories, ["category", "catagory"]
        )

        rev_col = find_column(
            categories, ["revenue", "sales", "amount"]
        )

        if cat_col and rev_col:
            fig = px.bar(
                categories,
                x=cat_col,
                y=rev_col,
                color=cat_col,
                title="Revenue by Category",
                template="plotly_dark"
            )

            st.plotly_chart(fig, use_container_width=True)
        else:
            st.warning("Category columns could not be identified.")
            st.dataframe(categories)

# ==========================================
# 8. SALES ANALYSIS
# ==========================================

elif page == "Sales Analysis":

    st.header("Sales Analysis")

    monthly = data["monthly"]

    if not monthly.empty:

        st.dataframe(monthly, use_container_width=True)

        date_col = find_column(
            monthly, ["month", "date", "period"]
        )

        rev_col = find_column(
            monthly, ["revenue", "sales", "amount"]
        )

        if date_col and rev_col:
            fig = px.bar(
                monthly,
                x=date_col,
                y=rev_col,
                title="Monthly Sales Analysis",
                template="plotly_dark"
            )

            st.plotly_chart(fig, use_container_width=True)

    else:
        st.error("Monthly revenue data not found.")

# ==========================================
# 9. PRODUCT PERFORMANCE
# ==========================================

elif page == "Product Performance":

    st.header("🏆 Product Performance")

    products = data["products"]

    if not products.empty:

        st.dataframe(products, use_container_width=True)

        product_col = find_column(
            products, ["product_name", "product", "product_id"]
        )

        revenue_col = find_column(
            products, ["revenue", "sales", "amount"]
        )

        if product_col and revenue_col:

            top_products = products.sort_values(
                revenue_col, ascending=False
            ).head(10)

            fig = px.bar(
                top_products,
                x=revenue_col,
                y=product_col,
                orientation="h",
                title="Top 10 Products by Revenue",
                template="plotly_dark"
            )

            st.plotly_chart(fig, use_container_width=True)

    else:
        st.error("Product data not found.")

# ==========================================
# 10. CUSTOMER ANALYSIS
# ==========================================

elif page == "Customer Analysis":

    st.header("👥 Customer Analytics")

    customers = data["customers"]

    if not customers.empty:

        st.dataframe(customers, use_container_width=True)

        st.subheader("Customer Data Overview")

        customer_col = find_column(
            customers, ["customer_id", "customer", "segment"]
        )

        value_col = find_column(
            customers, ["revenue", "sales", "amount", "orders"]
        )

        if customer_col and value_col:

            fig = px.bar(
                customers.head(15),
                x=customer_col,
                y=value_col,
                title="Customer Performance",
                template="plotly_dark"
            )

            st.plotly_chart(fig, use_container_width=True)

    else:
        st.error("Customer data not found.")

# ==========================================
# 11. DATA EXPLORER
# ==========================================

elif page == "Data Explorer":

    st.header("🔍 Gold Layer Data Explorer")

    for key, df in data.items():

        st.subheader(key.replace("_", " ").title())

        if not df.empty:

            st.write("Rows:", len(df))
            st.write("Columns:", len(df.columns))
            st.write("Column Names:", list(df.columns))

            st.dataframe(df, use_container_width=True)

        else:
            st.error(f"{FILES[key]} not found.")

# ==========================================
# 12. FOOTER
# ==========================================

st.markdown("---")

st.caption(
    "ShopSmart E-Commerce Data Engineering Project | "
    "Powered by AWS Glue, PySpark and Streamlit"
)
