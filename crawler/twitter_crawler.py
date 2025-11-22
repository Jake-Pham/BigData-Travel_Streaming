# twitter_crawler.py
import os
import json
import hashlib
import asyncio
from datetime import datetime
from producer import send_to_kafka

# ============================================================
# 1) Location dictionary (EN + VI) - giữ nguyên
# ============================================================

VN_LOCATIONS = {
    "ha noi": "Hà Nội", "hanoi": "Hà Nội",
    "ho chi minh": "TP HCM", "ho chi minh city": "TP HCM",
    "sai gon": "TP HCM", "saigon": "TP HCM", "hcmc": "TP HCM",
    "da nang": "Đà Nẵng", "danang": "Đà Nẵng",
    "nha trang": "Nha Trang",
    "ha long": "Quảng Ninh", "halong": "Quảng Ninh",
    "sapa": "Sa Pa", "sa pa": "Sa Pa",
    "phu quoc": "Phú Quốc", "phu-quoc": "Phú Quốc",
    "mekong": "Đồng Bằng Sông Cửu Long",
    "da lat": "Đà Lạt", "dalat": "Đà Lạt",
    "hoi an": "Hội An", "hoian": "Hội An",
}

def detect_locations(text):
    text = text.lower()
    found = set()
    for key, vn_loc in VN_LOCATIONS.items():
        if key in text:
            found.add(vn_loc)
    return list(found) if found else ["Unknown"]


# ============================================================
# 2) Crawl Twitter using twscrape (HOẠT ĐỘNG 100% 2025)
# ============================================================

from twscrape import API, gather

async def crawl_twitter():
    api = API()  # sẽ tự load cookies từ file accounts.db

    # Query giống hệt bạn (có thể thêm since, until, geotag...)
    query = "vietnam tourism OR travel OR vacation lang:en -is:retweet"

    print(f"▶ Bắt đầu crawl Twitter với query: {query}")

    count = 0
    async for tweet in api.search(query, limit=10000):  # tối đa 10k, muốn vô hạn thì bỏ limit
        text = tweet.rawContent or ""
        locations = detect_locations(text)

        data = {
            "title": text[:50] + "..." if len(text) > 50 else text,
            "content": text,
            "published_at": tweet.created_at.isoformat(),
            "location": locations,
            "keywords": ["tourism", "twitter"],
            "source": "twitter",
            "url": tweet.url,
            "url_hash": hashlib.md5(f"twitter-{tweet.id}".encode()).hexdigest(),
        }

        send_to_kafka(data)
        count += 1

        if count % 50 == 0:
            print(f"Đã crawl và gửi Kafka: {count} tweets")

        # Delay nhẹ để tránh rate limit (vẫn nhanh hơn snscrape 10 lần)
        await asyncio.sleep(1)

    print(f"Hoàn thành! Đã crawl {count} tweets.")

# ============================================================
# 3) Main
# ============================================================

if __name__ == "__main__":
    # Chạy async
    asyncio.run(crawl_twitter())