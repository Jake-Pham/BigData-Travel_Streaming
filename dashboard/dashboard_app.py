import streamlit as st
from streamlit_autorefresh import st_autorefresh
from pymongo import MongoClient
import pandas as pd
from datetime import datetime, timedelta

# =========================
# CONFIG MONGO
# =========================
#MONGO_URI = "mongodb://127.0.0.1:27017"
MONGO_URI = "mongodb://192.168.1.105:27017"
DB_NAME = "tourism_streaming"

client = MongoClient(MONGO_URI)
db = client[DB_NAME]

# =========================
# CACHE LẤY DATA (TTL 30s)
# =========================
@st.cache_data(ttl=30)
def get_df(collection_name, query=None, projection=None, sort=None, limit=0):
    coll = db[collection_name]
    query = query or {}
    projection = projection or {"_id": 0}
    cursor = coll.find(query, projection)
    if sort:
        cursor = cursor.sort(sort)
    if limit > 0:
        cursor = cursor.limit(limit)
    docs = list(cursor)
    if not docs:
        return pd.DataFrame()
    return pd.DataFrame(docs)


# =========================
# MAIN UI
# =========================
def main():
    # Auto refresh mỗi 30s
    st_autorefresh(interval=30 * 1000, key="auto-refresh")

    st.set_page_config(
        page_title="Tourism Realtime Dashboard",
        layout="wide"
    )

    st.title("📊 Tourism Realtime Dashboard")
    st.caption("Data từ Kafka → Spark → MongoDB (tourism_streaming)")

    # =========================
    # 1) OVERVIEW KPIs
    # =========================
    col1, col2, col3, col4 = st.columns(4)

    # Tổng bài trong raw_news
    raw_count = db["raw_news"].count_documents({})
    col1.metric("Tổng bài báo", raw_count)

    # Số location khác nhau
    distinct_locs = db["daily_location_stats"].distinct("location")
    col2.metric("Số địa điểm (location)", len(distinct_locs))

    # Số keyword khác nhau
    distinct_kw = db["keyword_stats"].distinct("kw")
    col3.metric("Số keyword", len(distinct_kw))

    # Bài 24h gần nhất
    now = datetime.utcnow()
    last24 = db["raw_news"].count_documents({
        "published_at": {"$gte": now - timedelta(hours=24)}
    })
    col4.metric("Bài 24h gần nhất", last24)

    st.markdown("---")

    # =========================
    # 2) HOURLY STATS (line chart)
    # =========================
    st.subheader("📈 Bài báo theo giờ (hourly_stats)")

    df_hourly = get_df(
        "hourly_stats",
        sort=[("published_hour", 1)]
    )
    if df_hourly.empty:
        st.info("Chưa có dữ liệu hourly_stats.")
    else:
        # Ensure sort & proper type
        df_hourly["published_hour"] = pd.to_datetime(df_hourly["published_hour"])
        df_hourly = df_hourly.sort_values("published_hour")
        df_hourly = df_hourly.set_index("published_hour")

        st.line_chart(df_hourly["articles"])

    st.markdown("---")

    # =========================
    # 3) DAILY LOCATION STATS
    # =========================
    st.subheader("📍 Bài báo theo địa điểm (daily_location_stats)")

    df_daily_loc = get_df(
        "daily_location_stats",
        sort=[("published_date", 1)]
    )

    if df_daily_loc.empty:
        st.info("Chưa có dữ liệu daily_location_stats.")
    else:
        # Filter theo ngày
        df_daily_loc["published_date"] = pd.to_datetime(df_daily_loc["published_date"]).dt.date
        all_dates = sorted(df_daily_loc["published_date"].unique())
        selected_date = st.selectbox(
            "Chọn ngày",
            options=all_dates,
            index=len(all_dates) - 1 if all_dates else 0
        )
        filtered = df_daily_loc[df_daily_loc["published_date"] == selected_date]

        # Bar chart theo location
        pivot_loc = filtered.pivot_table(
            index="location",
            values="articles",
            aggfunc="sum"
        ).sort_values("articles", ascending=False)

        st.bar_chart(pivot_loc)

    st.markdown("---")

    # =========================
    # 4) KEYWORD STATS
    # =========================
    st.subheader("🔑 Top keywords (keyword_stats)")

    df_kw = get_df(
        "keyword_stats",
        sort=[("published_date", 1)]
    )

    if df_kw.empty:
        st.info("Chưa có dữ liệu keyword_stats.")
    else:
        df_kw["published_date"] = pd.to_datetime(df_kw["published_date"]).dt.date
        all_dates_kw = sorted(df_kw["published_date"].unique())
        selected_date_kw = st.selectbox(
            "Chọn ngày (keywords)",
            options=all_dates_kw,
            index=len(all_dates_kw) - 1 if all_dates_kw else 0
        )

        filtered_kw = df_kw[df_kw["published_date"] == selected_date_kw]

        top_n = st.slider("Số keyword top", min_value=5, max_value=50, value=10)
        top_kw = (
            filtered_kw.groupby("kw")["articles"].sum()
            .sort_values(ascending=False)
            .head(top_n)
        )

        st.bar_chart(top_kw)

    st.markdown("---")

    # =========================
    # 5) TRENDING LOCATIONS
    # =========================
    st.subheader("🔥 Trending Locations (trending_locations)")

    df_trending = get_df(
        "trending_locations",
        sort=[("date", -1), ("score", -1)],
        limit=100
    )

    if df_trending.empty:
        st.info("Chưa có dữ liệu trending_locations.")
    else:
        # Convert date
        if "date" in df_trending.columns:
            df_trending["date"] = pd.to_datetime(df_trending["date"]).dt.date

        # Hiển thị bảng
        cols_show = [c for c in df_trending.columns if c not in ["_id"]]
        st.dataframe(
            df_trending[cols_show]
                .sort_values(["published_date", "score"], ascending=[False, False]),
            use_container_width=True
        )

    st.markdown("---")

    # =========================
    # 6) RAW NEWS - PREVIEW BÀI MỚI
    # =========================
    st.subheader("📰 Bài mới nhất (raw_news)")

    df_raw = get_df(
        "raw_news",
        sort=[("published_at", -1)],
        limit=20
    )

    if df_raw.empty:
        st.info("Chưa có dữ liệu raw_news.")
    else:
        # Format time
        if "published_at" in df_raw.columns:
            df_raw["published_at"] = pd.to_datetime(df_raw["published_at"])
        st.dataframe(
            df_raw[["title", "source", "location", "published_at", "url"]],
            use_container_width=True
        )


if __name__ == "__main__":
    main()
#streamlit run dashboard/dashboard_app.py