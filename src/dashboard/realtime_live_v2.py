"""
Real-time Events Dashboard - Live Business Monitoring
Ultra-fast updates with Redis caching for immediate insights
Features: Live Events, Active Users, Revenue Stream, Trending Products
"""
import sys
from pathlib import Path

project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

import hashlib
import os
import time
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
    page_title="Real-time Events | Live Dashboard",
    page_icon="🔴",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS with animations
st.markdown("""
<style>
    .live-title {
        font-size: 3.5rem;
        font-weight: 800;
        background: linear-gradient(120deg, #f093fb 0%, #f5576c 50%, #ff6b6b 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        animation: pulse 2s infinite;
    }
    @keyframes pulse {
        0%, 100% { opacity: 1; }
        50% { opacity: 0.7; }
    }
    .live-badge {
        display: inline-block;
        background-color: #ff6b6b;
        color: white;
        padding: 0.3rem 0.8rem;
        border-radius: 20px;
        font-size: 0.9rem;
        font-weight: 700;
        animation: blink 1.5s infinite;
    }
    @keyframes blink {
        0%, 100% { opacity: 1; }
        50% { opacity: 0.4; }
    }
    .metric-live {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        padding: 1.2rem;
        border-radius: 1rem;
        color: white;
        box-shadow: 0 4px 12px rgba(0,0,0,0.2);
        text-align: center;
    }
    .urgent-alert {
        background-color: #ff6b6b;
        color: white;
        padding: 1rem;
        border-radius: 0.5rem;
        margin: 1rem 0;
        font-weight: 600;
    }
</style>
""", unsafe_allow_html=True)

# Title with live indicator
st.markdown('<h1 class="live-title">🔴 LIVE Business Monitor</h1>', unsafe_allow_html=True)
st.markdown("<p style='text-align: center;'><span class='live-badge'>● LIVE</span> <strong>Real-time Data Stream | Auto-refresh Every 10 Seconds</strong></p>", unsafe_allow_html=True)
st.markdown("---")

# Redis Connection
@st.cache_resource
def get_redis_client():
    """Initialize Redis client for ultra-fast caching"""
    try:
        client = redis.Redis(host=RedisConfig.HOST, port=RedisConfig.PORT, db=0, decode_responses=True)
        client.ping()
        logger.info(f"✅ Redis LIVE: {RedisConfig.HOST}")
        return client
    except Exception as e:
        logger.warning(f"⚠️ Redis unavailable: {e}")
        return None

redis_client = get_redis_client()

# Database Connection
@st.cache_resource(ttl=300)
def get_db_connection():
    """Get Snowflake connection"""
    try:
        conn = get_snowflake_connection()
        logger.info("✅ Snowflake connected")
        return conn
    except Exception as e:
        logger.error(f"❌ Connection failed: {e}")
        return None

def query_realtime(query: str, query_name: str = "Query", cache_seconds: int = 10) -> pd.DataFrame:
    """Execute real-time query with aggressive caching (10-60 seconds)"""
    cache_key = f"rt:query:{hashlib.md5(query.encode()).hexdigest()}"
    
    # Check Redis cache (super short TTL for real-time)
    if redis_client:
        try:
            cached = redis_client.get(cache_key)
            if cached:
                logger.info(f"⚡ CACHE HIT: {query_name}")
                return pd.read_json(cached, orient='split')
        except Exception as e:
            logger.warning(f"Redis read error: {e}")
    
    # Execute query
    logger.info(f"🔄 LIVE QUERY: {query_name}")
    try:
        conn = get_db_connection()
        if not conn:
            return pd.DataFrame()
        
        df = pd.read_sql(query, conn)
        
        # Cache with short TTL
        if redis_client and not df.empty:
            try:
                redis_client.setex(cache_key, cache_seconds, df.to_json(orient='split'))
                logger.info(f"💾 Cached: {query_name} ({cache_seconds}s)")
            except Exception as e:
                logger.warning(f"Redis write error: {e}")
        
        return df
    except Exception as e:
        logger.error(f"❌ {query_name} failed: {e}")
        return pd.DataFrame()

# Sidebar
st.sidebar.header("⚡ Live Controls")

# Auto-refresh toggle
auto_refresh = st.sidebar.checkbox("🔄 Auto-Refresh (10s)", value=True)

# Time window selector
time_window = st.sidebar.selectbox(
    "⏱️ Time Window",
    ["Last 10 Minutes", "Last 30 Minutes", "Last Hour", "Last 3 Hours"],
    index=2
)

window_map = {"Last 10 Minutes": 10, "Last 30 Minutes": 30, "Last Hour": 60, "Last 3 Hours": 180}
minutes_back = window_map[time_window]

# Manual refresh
if st.sidebar.button("⚡ Force Refresh Now", use_container_width=True):
    if redis_client:
        try:
            # Clear only real-time cache keys
            for key in redis_client.scan_iter("rt:*"):
                redis_client.delete(key)
            st.sidebar.success("✅ Live cache cleared!")
        except:
            pass
    st.rerun()

# Connection status
conn = get_db_connection()
if conn:
    st.sidebar.success("✅ Database LIVE")
else:
    st.sidebar.error("❌ Database Offline")

if redis_client:
    st.sidebar.success("⚡ Redis Ultra-Fast Cache")
else:
    st.sidebar.warning("⚠️ No Cache (Slower)")

st.sidebar.markdown("---")
current_time = datetime.now().strftime('%H:%M:%S')
st.sidebar.info(f"🕒 Current Time: {current_time}\n📊 Database: {SnowflakeConfig.DATABASE}")

# Auto-refresh mechanism
if auto_refresh:
    time.sleep(10)
    st.rerun()

# ============================================
# 1. LIVE SUMMARY METRICS (Last Hour)
# ============================================
st.markdown("### ⚡ Live Performance Metrics (Last Hour)")

last_hour_query = f"""
WITH last_hour AS (
    SELECT
        COUNT(*) as total_events,
        COUNT(DISTINCT CUSTOMER_ID) as active_customers,
        COUNT(DISTINCT SESSION_ID) as active_sessions,
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'VIEW' THEN EVENT_ID END) as views,
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'ADD_TO_CART' THEN EVENT_ID END) as cart_adds,
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases,
        SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue,
        AVG(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT END) as avg_order_value
    FROM {SnowflakeConfig.DATABASE}.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(minute, -60, CURRENT_TIMESTAMP())
),
last_10min AS (
    SELECT
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases_10m,
        SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue_10m
    FROM {SnowflakeConfig.DATABASE}.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(minute, -10, CURRENT_TIMESTAMP())
)
SELECT h.*, m.purchases_10m, m.revenue_10m
FROM last_hour h, last_10min m
"""
live_metrics = query_realtime(last_hour_query, "Live Metrics", cache_seconds=10)

if not live_metrics.empty:
    row = live_metrics.iloc[0]
    
    # Top KPIs Row
    col1, col2, col3, col4, col5, col6 = st.columns(6)
    
    with col1:
        st.metric("🔥 Active Now", f"{int(row['ACTIVE_CUSTOMERS']):,}", "Customers")
    with col2:
        st.metric("💰 Revenue (1h)", f"${row['REVENUE']:,.0f}", f"+${row['REVENUE_10M']:,.0f} (10m)")
    with col3:
        st.metric("🛒 Purchases (1h)", f"{int(row['PURCHASES']):,}", f"+{int(row['PURCHASES_10M'])} (10m)")
    with col4:
        st.metric("👁️ Page Views", f"{int(row['VIEWS']):,}")
    with col5:
        conversion = (row['PURCHASES'] / row['VIEWS'] * 100) if row['VIEWS'] > 0 else 0
        st.metric("📊 Conversion", f"{conversion:.2f}%")
    with col6:
        st.metric("🎯 Avg Order", f"${row['AVG_ORDER_VALUE']:.2f}")
    
    # Real-time activity indicator
    st.markdown(f"**🟢 System Status:** LIVE | **📡 Events/Hour:** {int(row['TOTAL_EVENTS']):,} | **🔗 Active Sessions:** {int(row['ACTIVE_SESSIONS']):,}")

# ============================================
# 2. MINUTE-BY-MINUTE ACTIVITY (Last Hour)
# ============================================
st.markdown("---")
st.markdown("### 📊 Live Activity Stream (Last Hour)")

minute_activity_query = f"""
SELECT
    DATE_TRUNC('minute', EVENT_TIMESTAMP) as event_minute,
    COUNT(*) as total_events,
    COUNT(DISTINCT CUSTOMER_ID) as active_customers,
    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases,
    SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue
FROM {SnowflakeConfig.DATABASE}.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(minute, -{minutes_back}, CURRENT_TIMESTAMP())
GROUP BY 1
ORDER BY 1 DESC
"""
minute_data = query_realtime(minute_activity_query, "Minute Activity", cache_seconds=15)

if not minute_data.empty:
    col1, col2 = st.columns(2)
    
    with col1:
        # Live events stream
        events_fig = px.area(
            minute_data,
            x='EVENT_MINUTE',
            y='TOTAL_EVENTS',
            title='🔴 Live Event Stream',
            labels={'TOTAL_EVENTS': 'Events Count', 'EVENT_MINUTE': 'Time'},
            color_discrete_sequence=['#ff6b6b']
        )
        events_fig.update_layout(height=350, hovermode='x unified')
        st.plotly_chart(events_fig, use_container_width=True)
    
    with col2:
        # Live revenue stream
        revenue_fig = px.line(
            minute_data,
            x='EVENT_MINUTE',
            y='REVENUE',
            title='💰 Live Revenue Stream',
            markers=True,
            labels={'REVENUE': 'Revenue ($)', 'EVENT_MINUTE': 'Time'},
            color_discrete_sequence=['#2ca02c']
        )
        revenue_fig.update_layout(height=350, hovermode='x unified')
        st.plotly_chart(revenue_fig, use_container_width=True)

# ============================================
# 3. TRENDING PRODUCTS (Real-time)
# ============================================
st.markdown("---")
st.markdown("### 🔥 Trending Products RIGHT NOW")

trending_query = f"""
SELECT
    PRODUCT_ID,
    PRODUCT_NAME,
    CATEGORY,
    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'VIEW' THEN EVENT_ID END) as views,
    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'ADD_TO_CART' THEN EVENT_ID END) as cart_adds,
    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases,
    SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue,
    COUNT(*) as total_activity
FROM {SnowflakeConfig.DATABASE}.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(minute, -30, CURRENT_TIMESTAMP())
    AND PRODUCT_ID IS NOT NULL
GROUP BY 1, 2, 3
HAVING total_activity >= 5
ORDER BY total_activity DESC
LIMIT 15
"""
trending = query_realtime(trending_query, "Trending Products", cache_seconds=20)

if not trending.empty:
    col1, col2 = st.columns([2, 1])
    
    with col1:
        # Trending products chart
        trend_fig = px.bar(
            trending,
            x='TOTAL_ACTIVITY',
            y='PRODUCT_NAME',
            color='PURCHASES',
            orientation='h',
            title='🔥 Hottest Products (Last 30 Min)',
            hover_data=['VIEWS', 'CART_ADDS','REVENUE'],
            color_continuous_scale='Reds'
        )
        trend_fig.update_layout(height=500)
        st.plotly_chart(trend_fig, use_container_width=True)
    
    with col2:
        st.markdown("#### 🏆 Top Product Now")
        top = trending.iloc[0]
        st.success(f"""
        **{top['PRODUCT_NAME']}**
        
        🔥 **Activity:** {int(top['TOTAL_ACTIVITY'])} events  
        👁️ **Views:** {int(top['VIEWS'])}  
        🛒 **Cart Adds:** {int(top['CART_ADDS'])}  
        💰 **Purchases:** {int(top['PURCHASES'])}  
        💵 **Revenue:** ${top['REVENUE']:,.0f}  
        📂 **Category:** {top['CATEGORY']}
        """)
        
        # Activity breakdown
        st.markdown("#### 📊 Activity Breakdown")
        activity_data = pd.DataFrame({
            'Action': ['Views', 'Cart', 'Purchase'],
            'Count': [top['VIEWS'], top['CART_ADDS'], top['PURCHASES']]
        })
        activity_pie = px.pie(activity_data, values='Count', names='Action', hole=0.4)
        activity_pie.update_layout(height=250, showlegend=True)
        st.plotly_chart(activity_pie, use_container_width=True)

# ============================================
# 4. LIVE GEOGRAPHIC DISTRIBUTION
# ============================================
st.markdown("---")
st.markdown("### 🌍 Live Geographic Activity")

geo_query = f"""
SELECT
    COUNTRY,
    COUNT(DISTINCT CUSTOMER_ID) as customers,
    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases,
    SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue,
    COUNT(*) as total_events
FROM {SnowflakeConfig.DATABASE}.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(minute, -60, CURRENT_TIMESTAMP())
    AND COUNTRY IS NOT NULL
GROUP BY 1
ORDER BY total_events DESC
LIMIT 10
"""
geo_data = query_realtime(geo_query, "Geographic Live", cache_seconds=20)

if not geo_data.empty:
    col1, col2 = st.columns(2)
    
    with col1:
        geo_bar = px.bar(
            geo_data,
            x='COUNTRY',
            y='CUSTOMERS',
            color='REVENUE',
            title='🌍 Active Customers by Country',
            color_continuous_scale='Viridis'
        )
        geo_bar.update_layout(height=400)
        st.plotly_chart(geo_bar, use_container_width=True)
    
    with col2:
        geo_table = geo_data[['COUNTRY', 'CUSTOMERS', 'PURCHASES', 'REVENUE']]
        st.markdown("#### 🗺️ Country Stats")
        st.dataframe(
            geo_table.style.format({'REVENUE': '${:,.0f}'}),
            use_container_width=True,
            height=400,
            hide_index=True
        )

# ============================================
# 5. LIVE ALERTS & ANOMALIES
# ============================================
st.markdown("---")
st.markdown("### 🚨 Live Alerts & Insights")

# Check for anomalies
if not live_metrics.empty:
    row = live_metrics.iloc[0]
    
    col1, col2 = st.columns(2)
    
    with col1:
        # High traffic alert
        if row['ACTIVE_CUSTOMERS'] > 100:
            st.success("🎉 **HIGH TRAFFIC ALERT!** Increased customer activity detected!")
        elif row['ACTIVE_CUSTOMERS'] < 10:
            st.warning("⚠️ **LOW TRAFFIC WARNING** - Customer activity below normal levels")
        else:
            st.info("✅ **NORMAL TRAFFIC** - System operating within expected parameters")
    
    with col2:
        # Conversion alert
        conversion_rate = (row['PURCHASES'] / row['VIEWS'] * 100) if row['VIEWS'] > 0 else 0
        if conversion_rate > 5:
            st.success(f"🎯 **EXCELLENT CONVERSION!** {conversion_rate:.2f}% conversion rate")
        elif conversion_rate < 1:
            st.warning(f"⚠️ **LOW CONVERSION** {conversion_rate:.2f}% - Review funnel issues")
        else:
            st.info(f"✅ **HEALTHY CONVERSION** {conversion_rate:.2f}%")

# Footer with timestamp
st.markdown("---")
col1, col2, col3 = st.columns(3)
with col1:
    st.caption(f"⏱️ Window: {time_window}")
with col2:
    st.caption(f"🔄 Last Update: {datetime.now().strftime('%H:%M:%S')}")
with col3:
    cache_status = "⚡ Ultra-Fast" if redis_client else "🐌 No Cache"
    st.caption(f"Cache: {cache_status}")

st.caption("💡 **Tip:** Enable auto-refresh for continuous live monitoring | Data updates every 10 seconds")
