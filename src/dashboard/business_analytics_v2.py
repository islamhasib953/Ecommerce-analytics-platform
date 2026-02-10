"""
Business Analytics Dashboard - Complete with Redis Caching
Comprehensive business intelligence from DBT models
Features: Revenue Analysis, Product Performance, Category Insights, Customer Behavior
"""
import sys
from pathlib import Path

project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

import hashlib
import json
import os
from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import redis
import streamlit as st
from plotly.subplots import make_subplots

from config import RedisConfig, SnowflakeConfig
from src.utils import get_logger, get_snowflake_connection

logger = get_logger(__name__)

# Page Configuration
st.set_page_config(
    page_title="Business Analytics | E-Commerce",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-title {
        font-size: 3.5rem;
        font-weight: 800;
        background: linear-gradient(120deg, #1f77b4, #ff7f0e, #2ca02c);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        margin-bottom: 0.5rem;
    }
    .kpi-card {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        padding: 1.5rem;
        border-radius: 1rem;
        color: white;
        text-align: center;
        box-shadow: 0 8px 16px rgba(0,0,0,0.15);
    }
    .section-header {
        font-size: 2rem;
        font-weight: 700;
        color: #1f77b4;
        margin-top: 2rem;
        border-bottom: 3px solid #1f77b4;
        padding-bottom: 0.5rem;
    }
</style>
""", unsafe_allow_html=True)

# Title
st.markdown('<h1 class="main-title">📊 Business Analytics Dashboard</h1>', unsafe_allow_html=True)
st.markdown("<p style='text-align: center; font-size: 1.2rem;'><strong>Data-Driven Business Intelligence | Powered by DBT & Redis</strong></p>", unsafe_allow_html=True)
st.markdown("---")

# Redis Connection
@st.cache_resource
def get_redis_client():
    """Initialize Redis client"""
    try:
        client = redis.Redis(host=RedisConfig.HOST, port=RedisConfig.PORT, db=0, decode_responses=True)
        client.ping()
        logger.info(f"✅ Redis connected: {RedisConfig.HOST}")
        return client
    except Exception as e:
        logger.warning(f"⚠️ Redis unavailable: {e}")
        return None

redis_client = get_redis_client()

# Database Connection
@st.cache_resource(ttl=600)
def get_db_connection():
    """Get Snowflake connection"""
    try:
        conn = get_snowflake_connection()
        logger.info("✅ Snowflake connected")
        return conn
    except Exception as e:
        logger.error(f"❌ Connection failed: {e}")
        st.error("⚠️ Database connection error")
        return None

def query_with_cache(query: str, query_name: str = "Query", ttl: int = 300) -> pd.DataFrame:
    """Execute query with Redis caching"""
    # Generate cache key
    cache_key = f"dashboard:query:{hashlib.md5(query.encode()).hexdigest()}"
    
    # Try Redis cache first
    if redis_client:
        try:
            cached_data = redis_client.get(cache_key)
            if cached_data:
                logger.info(f"✅ Cache HIT: {query_name}")
                return pd.read_json(cached_data, orient='split')
        except Exception as e:
            logger.warning(f"Redis read error: {e}")
    
    # Cache miss - execute query
    logger.info(f"📊 Cache MISS: {query_name} - Executing query")
    try:
        conn = get_db_connection()
        if not conn:
            return pd.DataFrame()
        
        df = pd.read_sql(query, conn)
        logger.info(f"✅ {query_name}: {len(df)} rows")
        
        # Store in Redis cache
        if redis_client and not df.empty:
            try:
                redis_client.setex(cache_key, ttl, df.to_json(orient='split'))
                logger.info(f"💾 Cached: {query_name} (TTL: {ttl}s)")
            except Exception as e:
                logger.warning(f"Redis write error: {e}")
        
        return df
    except Exception as e:
        logger.error(f"❌ {query_name} failed: {e}")
        st.warning(f"⚠️ {query_name} unavailable. Run DBT models first.")
        return pd.DataFrame()

# Sidebar
st.sidebar.header("🎛️ Dashboard Controls")

# Date Range Filter
date_range = st.sidebar.selectbox(
    "📅 Time Period",
    ["Last 7 Days", "Last 14 Days", "Last 30 Days", "Last 90 Days"],
    index=2
)

days_map = {"Last 7 Days": 7, "Last 14 Days": 14, "Last 30 Days": 30, "Last 90 Days": 90}
days_back = days_map[date_range]

# Refresh button
if st.sidebar.button("🔄 Refresh Data", use_container_width=True):
    if redis_client:
        try:
            redis_client.flushdb()
            st.sidebar.success("✅ Cache cleared!")
        except:
            pass
    st.cache_data.clear()
    st.rerun()

# Status indicators
conn = get_db_connection()
if conn:
    st.sidebar.success("✅ Database Connected")
else:
    st.sidebar.error("❌ Database Disconnected")

if redis_client:
    st.sidebar.success("✅ Redis Cache Active")
else:
    st.sidebar.warning("⚠️ Redis Cache Unavailable")

st.sidebar.markdown("---")
st.sidebar.info(f"📊 Database: {SnowflakeConfig.DATABASE}\n📁 Schema: RAW_DATA_ANALYTICS (Gold Layer)\n🕒 Last update: {datetime.now().strftime('%H:%M:%S')}")

# ============================================
# 1. KEY PERFORMANCE INDICATORS
# ============================================
st.markdown('<h2 class="section-header">💎 Key Performance Indicators</h2>', unsafe_allow_html=True)

daily_sales_query = f"""
SELECT *
FROM {SnowflakeConfig.DATABASE}.RAW_DATA_ANALYTICS.DAILY_SALES_SUMMARY
WHERE EVENT_DATE >= DATEADD(day, -{days_back}, CURRENT_DATE)
ORDER BY EVENT_DATE DESC
"""
daily_sales = query_with_cache(daily_sales_query, "Daily Sales KPIs", ttl=180)

if not daily_sales.empty:
    # Calculate aggregated KPIs
    total_revenue = daily_sales['TOTAL_REVENUE'].sum()
    total_orders = daily_sales['TOTAL_ORDERS'].sum()
    unique_customers = daily_sales['UNIQUE_CUSTOMERS'].sum()
    avg_order_value = daily_sales['AVG_ORDER_VALUE'].mean()
    conversion_rate = daily_sales['VIEW_TO_PURCHASE_RATE_PCT'].mean()
    growth_rate = daily_sales['DAY_OVER_DAY_GROWTH_PCT'].mean()
    
    # Additional Advanced Metrics
    revenue_per_customer = total_revenue / unique_customers if unique_customers > 0 else 0
    total_views = daily_sales['TOTAL_VIEWS'].sum()
    total_cart_adds = daily_sales['TOTAL_ADD_TO_CART'].sum()
    cart_abandonment_rate = ((total_cart_adds - total_orders) / total_cart_adds * 100) if total_cart_adds > 0 else 0
    view_to_cart_rate = (total_cart_adds / total_views * 100) if total_views > 0 else 0
    
    # Display Primary KPIs
    col1, col2, col3, col4, col5, col6 = st.columns(6)
    
    with col1:
        st.metric("💵 Total Revenue", f"${total_revenue:,.0f}", f"{growth_rate:+.1f}%")
    with col2:
        st.metric("🛒 Total Orders", f"{int(total_orders):,}")
    with col3:
        st.metric("👥 Customers", f"{int(unique_customers):,}")
    with col4:
        st.metric("💳 Avg Order", f"${avg_order_value:.2f}")
    with col5:
        st.metric("📊 Conversion", f"{conversion_rate:.2f}%")
    with col6:
        items_per_order = daily_sales['ITEMS_PER_ORDER'].mean()
        st.metric("📦 Items/Order", f"{items_per_order:.1f}")
    
    # Additional Advanced Metrics Row
    st.markdown("---")
    col7, col8, col9, col10 = st.columns(4)
    
    with col7:
        st.metric("💰 Revenue/Customer", f"${revenue_per_customer:.2f}", 
                 help="Average revenue generated per unique customer")
    with col8:
        st.metric("🛒 Cart Abandonment", f"{cart_abandonment_rate:.1f}%",
                 delta=f"{-cart_abandonment_rate:.1f}%" if cart_abandonment_rate < 50 else f"{cart_abandonment_rate:.1f}%",
                 delta_color="inverse",
                 help="Percentage of carts not converted to purchases")
    with col9:
        st.metric("👁️ View → Cart Rate", f"{view_to_cart_rate:.2f}%",
                 help="Percentage of product views that result in cart additions")
    with col10:
        total_items = daily_sales['ITEMS_PER_ORDER'].sum() * total_orders
        st.metric("📦 Total Items Sold", f"{int(total_items):,}",
                 help="Total number of items sold across all orders")
    
    # Revenue Trend with Moving Average
    st.markdown("### 📈 Revenue Performance & Trends")
    fig_revenue = go.Figure()
    fig_revenue.add_trace(go.Scatter(
        x=daily_sales['EVENT_DATE'],
        y=daily_sales['TOTAL_REVENUE'],
        name='Daily Revenue',
        mode='lines+markers',
        line=dict(color='#1f77b4', width=3),
        marker=dict(size=8)
    ))
    fig_revenue.add_trace(go.Scatter(
        x=daily_sales['EVENT_DATE'],
        y=daily_sales['REVENUE_7DAY_AVG'],
        name='7-Day Moving Avg',
        line=dict(color='#ff7f0e', width=2, dash='dash')
    ))
    fig_revenue.update_layout(
        title='Revenue Trend Analysis',
        hovermode='x unified',
        height=450,
        showlegend=True,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    st.plotly_chart(fig_revenue, use_container_width=True)
    
    # Advanced Metrics Grid
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("#### 🎯 Conversion Funnel Metrics")
        funnel_fig = go.Figure(go.Funnel(
            y=['Views', 'Add to Cart', 'Purchases'],
            x=[
                daily_sales['TOTAL_VIEWS'].sum(),
                daily_sales['TOTAL_ADD_TO_CART'].sum(),
                total_orders
            ],
            textinfo="value+percent initial",
            marker={"color": ["#1f77b4", "#ff7f0e", "#2ca02c"]}
        ))
        funnel_fig.update_layout(height=350)
        st.plotly_chart(funnel_fig, use_container_width=True)
    
    with col2:
        st.markdown("#### 📊 Daily Order Distribution")
        orders_fig = px.bar(
            daily_sales.head(14),
            x='EVENT_DATE',
            y='TOTAL_ORDERS',
            color='DAY_OF_WEEK',
            title='Orders by Day of Week'
        )
        orders_fig.update_layout(height=350, showlegend=True)
        st.plotly_chart(orders_fig, use_container_width=True)

# ============================================
# 2. PRODUCT PERFORMANCE ANALYSIS
# ============================================
st.markdown('<h2 class="section-header">🎁 Product Performance Analysis</h2>', unsafe_allow_html=True)

products_query = f"""
SELECT *
FROM {SnowflakeConfig.DATABASE}.RAW_DATA_ANALYTICS.PRODUCT_PERFORMANCE
ORDER BY TOTAL_REVENUE DESC
LIMIT 50
"""
products = query_with_cache(products_query, "Product Performance", ttl=240)

if not products.empty:
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.markdown("#### 🏆 Top 20 Products by Revenue")
        top_products = products.head(20)
        prod_fig = px.bar(
            top_products,
            x='TOTAL_REVENUE',
            y='PRODUCT_NAME',
            color='CATEGORY',
            orientation='h',
            title='Revenue Leaders',
            hover_data=['TOTAL_PURCHASES', 'AVG_SELLING_PRICE']
        )
        prod_fig.update_layout(height=600)
        st.plotly_chart(prod_fig, use_container_width=True)
    
    with col2:
        st.markdown("#### 📊 Product Metrics")
        top_product = products.iloc[0]
        st.info(f"""
        **🥇 Top Product**  
        {top_product['PRODUCT_NAME']}
        
        **Revenue:** ${top_product['TOTAL_REVENUE']:,.0f}  
        **Sales:** {int(top_product['TOTAL_PURCHASES']):,}  
        **Avg Price:** ${top_product['AVG_SELLING_PRICE']:.2f}  
        **Units Sold:** {int(top_product['TOTAL_QUANTITY_SOLD']):,}  
        **Conversion:** {top_product['VIEW_TO_PURCHASE_RATE_PCT']:.1f}%
        """)
        
        # Product Health Status
        active_products = len(products[products['PRODUCT_STATUS'] == 'Active'])
        st.metric("🟢 Active Products", active_products)
        st.metric("📦 Total Products", len(products))
    
    # Performance Score Distribution
    st.markdown("#### ⭐ Performance Score Distribution")
    score_fig = px.scatter(
        products.head(30),
        x='TOTAL_PURCHASES',
        y='TOTAL_REVENUE',
        size='PERFORMANCE_SCORE',
        color='CATEGORY',
        hover_name='PRODUCT_NAME',
        title='Product Performance Matrix',
        labels={'TOTAL_PURCHASES': 'Total Sales', 'TOTAL_REVENUE': 'Revenue ($)'}
    )
    score_fig.update_layout(height=450)
    st.plotly_chart(score_fig, use_container_width=True)

# ============================================
# 3. CATEGORY PERFORMANCE
# ============================================
st.markdown('<h2 class="section-header">📂 Category Performance & Market Share</h2>', unsafe_allow_html=True)

categories_query = f"""
SELECT *
FROM {SnowflakeConfig.DATABASE}.RAW_DATA_ANALYTICS.CATEGORY_PERFORMANCE
ORDER BY TOTAL_REVENUE DESC
"""
categories = query_with_cache(categories_query, "Category Performance", ttl=240)

if not categories.empty:
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("#### 🥧 Revenue by Category (Market Share)")
        cat_pie = px.pie(
            categories,
            values='TOTAL_REVENUE',
            names='CATEGORY',
            title='Category Market Share',
            hole=0.4,
            color_discrete_sequence=px.colors.qualitative.Set3
        )
        cat_pie.update_traces(textposition='inside', textinfo='percent+label')
        cat_pie.update_layout(height=400)
        st.plotly_chart(cat_pie, use_container_width=True)
    
    with col2:
        st.markdown("#### 📊 Category Health Scores")
        health_fig = px.bar(
            categories,
            x='CATEGORY',
            y='CATEGORY_HEALTH_SCORE',
            color='CATEGORY_HEALTH_SCORE',
            color_continuous_scale='RdYlGn',
            title='Health Score (0-100)'
        )
        health_fig.update_layout(height=400, showlegend=False)
        st.plotly_chart(health_fig, use_container_width=True)
    
    # Category Details Table
    st.markdown("#### 📋 Detailed Category Metrics")
    display_cols = ['CATEGORY', 'TOTAL_REVENUE', 'TOTAL_ORDERS', 'AVG_ORDER_VALUE', 
                   'CONVERSION_RATE_PCT', 'MARKET_SHARE_PCT', 'GROWTH_TREND']
    st.dataframe(
        categories[display_cols].style.format({
            'TOTAL_REVENUE': '${:,.0f}',
            'TOTAL_ORDERS': '{:,}',
            'AVG_ORDER_VALUE': '${:.2f}',
            'CONVERSION_RATE_PCT': '{:.2f}%',
            'MARKET_SHARE_PCT': '{:.1f}%'
        }),
        use_container_width=True,
        height=300
    )

# ============================================
# 4. HOURLY PATTERNS & OPTIMIZATION
# ============================================
st.markdown('<h2 class="section-header">⏰ Hourly Patterns & Peak Times</h2>', unsafe_allow_html=True)

hourly_query = f"""
SELECT *
FROM {SnowflakeConfig.DATABASE}.RAW_DATA_ANALYTICS.HOURLY_PATTERNS
ORDER BY EVENT_HOUR
"""
hourly = query_with_cache(hourly_query, "Hourly Patterns", ttl=300)

if not hourly.empty:
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("#### 📈 Revenue by Hour of Day")
        hourly_revenue = px.line(
            hourly,
            x='EVENT_HOUR',
            y='TOTAL_REVENUE',
            markers=True,
            title='Hourly Revenue Pattern'
        )
        hourly_revenue.add_scatter(
            x=hourly['EVENT_HOUR'],
            y=hourly['REVENUE_7DAY_AVG'],
            mode='lines',
            name='7-Day Avg',
            line=dict(dash='dash')
        )
        hourly_revenue.update_layout(height=350)
        st.plotly_chart(hourly_revenue, use_container_width=True)
    
    with col2:
        st.markdown("#### 🎯 Conversion Rate by Hour")
        hourly_conv = px.bar(
            hourly,
            x='EVENT_HOUR',
            y='VIEW_TO_PURCHASE_RATE_PCT',
            color='TRAFFIC_CLASSIFICATION',
            title='Hourly Conversion Rates'
        )
        hourly_conv.update_layout(height=350)
        st.plotly_chart(hourly_conv, use_container_width=True)
    
    # Peak Hours Summary
    st.markdown("#### 🌟 Peak Performance Hours")
    peak_hours = hourly.nlargest(6, 'TOTAL_REVENUE')[['EVENT_HOUR', 'TIME_PERIOD', 'TOTAL_REVENUE', 
                                                        'TOTAL_ORDERS', 'TRAFFIC_CLASSIFICATION']]
    st.dataframe(peak_hours, use_container_width=True, hide_index=True)

# Footer
st.markdown("---")
col1, col2, col3 = st.columns(3)
with col1:
    st.caption(f"📅 Data Period: {date_range}")
with col2:
    st.caption(f"🔄 Last Updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
with col3:
    cache_status = "Active" if redis_client else "Inactive"
    st.caption(f"💾 Cache Status: {cache_status}")
