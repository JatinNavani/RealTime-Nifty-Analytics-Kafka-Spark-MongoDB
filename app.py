import streamlit as st
import pymongo
import time

st.set_page_config(page_title="NIFTY Real-Time Dashboard", page_icon="📈", layout="wide")

@st.cache_resource
def get_mongo_client():
    return pymongo.MongoClient("mongodb://localhost:27017/")

client = get_mongo_client()
db = client["market"]
prices_collection = db["nifty_prices"]
ma_collection = db["nifty_moving_averages"]

st.title("📈 NIFTY Real-Time Dashboard")
st.markdown("---")

st.sidebar.header("Settings")
auto_refresh = st.sidebar.checkbox("Auto Refresh", value=True)
refresh_interval = st.sidebar.slider("Refresh Interval (seconds)", 1, 10, 2)
if st.sidebar.button("🔄 Refresh Now"):
    st.rerun()

placeholder = st.empty()

def render_dashboard():
    latest_price = prices_collection.find_one(sort=[("_id", pymongo.DESCENDING)])
    latest_ma = ma_collection.find_one(sort=[("_id", pymongo.DESCENDING)])

    with placeholder.container():
        st.markdown("### ")
        if latest_price:
            price = latest_price.get("price", 0)
            timestamp = latest_price.get("timestamp", "N/A")
            ma_value = latest_ma.get("ma_5sec") if latest_ma else None

            col1, col2, col3 = st.columns(3)
            col1.metric("Current Price", f"₹{price:.2f}")
            col2.metric("5-sec Moving Average", f"₹{ma_value:.2f}" if ma_value else "Calculating...")
            col3.metric("Last Updated", timestamp)
        else:
            st.warning("No data found in MongoDB.")

# Continuous refresh loop
while True:
    render_dashboard()
    if not auto_refresh:
        break
    time.sleep(refresh_interval)
