"""Configuration and shared helpers for the DiGA web-crawling project."""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import os
import re
from pathlib import Path
from urllib.parse import urlparse

PROJECT_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("DATA_DIR", PROJECT_DIR / "data"))
RAW_DIR = DATA_DIR / "raw"
MEDIA_DIR = DATA_DIR / "media"
RUN_ID = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
CRAWLED_AT = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
USER_AGENT = os.environ.get(
    "CRAWLER_USER_AGENT",
    "UniversityDataEngineeringProject/1.0 (educational research; contact: replace-with-your-email)"
)

# Three candidate dynamic website sources. Check each site's current Terms and robots.txt
# before running. Change or remove a source if automated crawling is not permitted.
SITES = [
    {
        "name": "BfArM DiGA Directory",
        "domain": "diga.bfarm.de",
        "start_urls": ["https://diga.bfarm.de/de/verzeichnis"],
        "allowed_prefixes": ["/de/verzeichnis"],
        "max_pages": int(os.environ.get("MAX_PAGES_PER_SITE", "350")),
    },
    {
        "name": "Google Play Germany",
        "domain": "play.google.com",
        "start_urls": [
            "https://play.google.com/store/search?q=gesundheit&c=apps&hl=de&gl=DE"
        ],
        "allowed_prefixes": ["/store"],
        "max_pages": int(os.environ.get("MAX_PAGES_PER_SITE", "350")),
    },
    {
        "name": "Apple App Store Germany",
        "domain": "apps.apple.com",
        "start_urls": ["https://apps.apple.com/de/genre/ios-medizin/id6020"],
        "allowed_prefixes": ["/de"],
        "max_pages": int(os.environ.get("MAX_PAGES_PER_SITE", "350")),
    },
]

RESPECT_ROBOTS_TXT = True
REQUEST_DELAY_SECONDS = float(os.environ.get("CRAWL_DELAY", "2.0"))
NAVIGATION_TIMEOUT_MS = 45000
MAX_MEDIA_PER_PAGE = 5
MAX_MEDIA_BYTES = 3 * 1024 * 1024


def ensure_dirs():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MEDIA_DIR.mkdir(parents=True, exist_ok=True)


def domain_of(url: str) -> str:
    return (urlparse(url).hostname or "").lower()


def stable_id(value: str, length: int = 32) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="ignore")).hexdigest()[:length]


def clean(value) -> str:
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value)).strip()


def save_csv(name: str, rows: list[dict]):
    if not rows:
        return
    path = RAW_DIR / f"{name}_{RUN_ID}.csv"
    keys = list(dict.fromkeys(k for row in rows for k in row.keys()))
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=keys, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} rows -> {path}")
