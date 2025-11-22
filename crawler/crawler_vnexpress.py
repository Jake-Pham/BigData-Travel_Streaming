import requests
from bs4 import BeautifulSoup
from datetime import datetime
import json
import hashlib
from kafka import KafkaProducer
from producer import send_to_kafka

# CONFIG
KAFKA_SERVER = "192.168.1.105:9092"   # Ubuntu Kafka
TOPIC = "tourism_stream"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

# LIST OF VIETNAM LOCATIONS
VIETNAM_LOCATIONS = [
    "Hà Nội", "TP HCM", "Hồ Chí Minh", "Đà Nẵng", "Vũng Tàu", "Nha Trang",
    "Phú Quốc", "Huế", "Đà Lạt", "Sa Pa", "Sapa", "Quảng Ninh", "Hải Phòng",
    "Thanh Hóa", "Nghệ An", "Quảng Nam", "Quảng Ngãi", "Bình Định",
    "Phú Yên", "Khánh Hòa", "Cần Thơ", "Sóc Trăng", "Cà Mau", "Hà Giang",
    "Bắc Ninh", "Bắc Giang", "Lào Cai", "Điện Biên", "Sơn La", "Lạng Sơn",
]

def detect_location(text):
    text_lower = text.lower()
    for loc in VIETNAM_LOCATIONS:
        if loc.lower() in text_lower:
            return loc
    return "Unknown"

# GET DETAIL PAGE
def get_article_detail(url):
    try:
        html = requests.get(url, timeout=10).text
    except Exception:
        return None

    soup = BeautifulSoup(html, "html.parser")
    content_div = soup.select_one(".fck_detail")
    if not content_div:
        return None

    content = content_div.get_text(" ", strip=True)

    # Published datetime
    published_raw = soup.find("meta", {"itemprop": "datePublished"})
    if published_raw:
        published_at = published_raw.get("content")
    else:
        published_at = datetime.utcnow().isoformat()

    return content, published_at

# HASH FUNCTION
def make_hash(url):
    return hashlib.md5(url.encode("utf-8")).hexdigest()

# MAIN CRAWLER
def crawl_vnexpress():
    url = "https://vnexpress.net/du-lich"

    try:
        html = requests.get(url, timeout=10).text
    except:
        print("❌ ERROR: Cannot fetch main page")
        return

    soup = BeautifulSoup(html, "html.parser")
    articles = soup.select(".item-news")

    for a in articles:
        tag = a.select_one("h3 a")
        if not tag:
            continue

        title = tag.text.strip()
        link = tag["href"]

        detail = get_article_detail(link)
        if not detail:
            continue

        content, published_at = detail

        # Auto detect location
        combined_text = f"{title} {content}"
        location = detect_location(combined_text)

        # Simple keywords
        keywords = []
        if location != "Unknown":
            keywords.append(location.lower())
        keywords.append("du lịch")

        # URL HASH chống trùng
        url_hash = make_hash(link)

        # Final JSON (raw format for Spark)
        data = {
            "source": "vnexpress",
            "title": title,
            "content": content,
            "url": link,
            "url_hash": url_hash,
            "published_at": published_at,
            "location": location,
            "keywords": keywords,
        }

        # === ĐẨY VÀO KAFKA ===
        send_to_kafka(data)

# RUN
if __name__ == "__main__":
    crawl_vnexpress()
