"""Configuration for the Global Product Recall and Consumer Safety crawler."""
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
    "UniversityProductSafetyResearchCrawler/1.0"
)

SITES = [
    {
        "name": "EU Safety Gate",
        "domain": "ec.europa.eu",
        "start_urls": [
            "https://ec.europa.eu/safety-gate-alerts/screen/search?resetSearch=true"
        ],
        "allowed_prefixes": ["/safety-gate-alerts/"],
        "max_pages": 350,
    },
    {
        "name": "UK OPSS",
        "domain": "www.gov.uk",
        "start_urls": [
            "https://www.gov.uk/product-safety-alerts-reports-recalls"
        ],
        "allowed_prefixes": ["/product-safety-alerts-reports-recalls"],
        "max_pages": 350,
    },
    {
        "name": "Health Canada",
        "domain": "recalls-rappels.canada.ca",
        "start_urls": [
            "https://recalls-rappels.canada.ca/en"
        ],
        "allowed_prefixes": ["/en"],
        "max_pages": 100,
    },
    {
        "name": "US CPSC",
        "domain": "www.cpsc.gov",
        "start_urls": [
            "https://www.cpsc.gov/Recalls"
        ],
        "allowed_prefixes": ["/Recalls"],
        "max_pages": 350,
    },
]

RESPECT_ROBOTS_TXT = True
REQUEST_DELAY_SECONDS = float(os.environ.get("CRAWL_DELAY", "2.0"))
NAVIGATION_TIMEOUT_MS = 60000
MAX_MEDIA_PER_PAGE = 5
MAX_MEDIA_BYTES = 3 * 1024 * 1024


def ensure_dirs():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MEDIA_DIR.mkdir(parents=True, exist_ok=True)


def domain_of(url: str) -> str:
    return (urlparse(url).hostname or "").lower()


def stable_id(value: str, length: int = 32) -> str:
    return hashlib.sha256(
        value.encode("utf-8", errors="ignore")
    ).hexdigest()[:length]


def clean(value) -> str:
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value)).strip()


def save_csv(name: str, rows: list[dict]):
    if not rows:
        return

    path = RAW_DIR / f"{name}_{RUN_ID}.csv"
    keys = list(dict.fromkeys(
        key for row in rows for key in row.keys()
    ))

    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=keys,
            extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved {len(rows)} rows -> {path}")
