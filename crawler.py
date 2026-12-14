"""Global Product Recall and Consumer Safety Monitoring crawler."""

import asyncio
import csv
import hashlib
import os
import re
import time
from pathlib import Path
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests
from playwright.async_api import async_playwright

from config import SITES, USER_AGENT, REQUEST_DELAY_SECONDS

BASE = Path(__file__).resolve().parent
RAW_DIR = BASE / "data" / "raw"
MEDIA_DIR = BASE / "data" / "media"

RAW_DIR.mkdir(parents=True, exist_ok=True)
MEDIA_DIR.mkdir(parents=True, exist_ok=True)

# Source-specific limits for the production crawl.
SOURCE_LIMITS = {
    "UK OPSS": {"pages": 25, "records": 900},
    "US CPSC": {"pages": 25, "records": 220},
    "EU Safety Gate": {"pages": 14, "records": 110},
    "Health Canada": {"pages": 2, "records": 20},
}

MAX_LISTING_PAGES = int(os.getenv("MAX_LISTING_PAGES", "2"))
MAX_RECORDS_PER_SOURCE = int(os.getenv("MAX_RECORDS_PER_SOURCE", "10"))
MAX_MEDIA_BYTES = 5 * 1024 * 1024

session = requests.Session()
session.headers.update({"User-Agent": USER_AGENT})
robots_cache = {}


def clean(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()


def stable_id(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]


def robots_allowed(url):
    parsed = urlparse(url)
    root = f"{parsed.scheme}://{parsed.netloc}"

    if root not in robots_cache:
        parser = RobotFileParser()
        try:
            response = session.get(root + "/robots.txt", timeout=20)
            response.raise_for_status()
            parser.parse(response.text.splitlines())
            robots_cache[root] = parser
        except Exception as exc:
            print("ROBOTS CHECK FAILED - refusing URL:", root, str(exc)[:150])
            robots_cache[root] = None

    parser = robots_cache[root]
    return bool(parser and parser.can_fetch(USER_AGENT, url))


def download_media(url, record_id, source):
    if not url or not robots_allowed(url):
        return None

    try:
        response = session.get(
            url, timeout=30, stream=True,
            headers={"User-Agent": USER_AGENT}
        )
        response.raise_for_status()

        content_type = response.headers.get("Content-Type", "").lower()

        if not (
            content_type.startswith("image/")
            or "application/pdf" in content_type
        ):
            response.close()
            return None

        content = bytearray()
        for chunk in response.iter_content(65536):
            content.extend(chunk)
            if len(content) > MAX_MEDIA_BYTES:
                response.close()
                print("MEDIA SKIPPED - file exceeds size limit:", url)
                return None

        response.close()

        if not content:
            return None

        if "pdf" in content_type:
            extension = ".pdf"
        elif "png" in content_type:
            extension = ".png"
        elif "webp" in content_type:
            extension = ".webp"
        else:
            extension = ".jpg"

        filename = record_id + "_" + stable_id(url)[:8] + extension
        path = MEDIA_DIR / filename
        path.write_bytes(content)

        return {
            "media_id": stable_id(record_id + url),
            "record_id": record_id,
            "source": source,
            "media_url": url,
            "local_path": str(path),
            "media_type": content_type,
            "file_size_bytes": len(content),
        }

    except Exception as exc:
        print("MEDIA ERROR:", str(exc)[:150])
        return None


def extract_notice_id(text, source, url):
    if source == "EU Safety Gate":
        match = re.search(r"SR/\d+/\d+", text)
        if match:
            return match.group(0)

    if source == "UK OPSS":
        match = re.search(r"\((\d{4}-\d{4})\)", text)
        if match:
            return match.group(1)

    return url.rstrip("/").split("/")[-1]


async def collect_uk(page, site, source):
    records = []
    base_url = site["start_urls"][0]

    for number in range(1, MAX_LISTING_PAGES + 1):
        url = base_url if number == 1 else f"{base_url}?page={number}"

        if not robots_allowed(url):
            print("ROBOTS BLOCKED:", url)
            break

        await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(1500)

        links = await page.locator(
            'a[href*="/product-safety-alerts-reports-recalls/product-"]'
        ).evaluate_all(
            "(els) => els.map(a => ({url:a.href,title:a.innerText.trim()}))"
        )

        for item in links:
            if item["url"]:
                records.append({
                    "source": source,
                    "url": item["url"],
                    "title": clean(item["title"]),
                    "listing_text": "",
                    "media_urls": [],
                })

        print(source, "listing page", number, "- links:", len(links))
        await asyncio.sleep(REQUEST_DELAY_SECONDS)

    return records


async def collect_canada(page, site, source):
    records = []

    for number in range(MAX_LISTING_PAGES):
        url = f"https://recalls-rappels.canada.ca/en?page=%2C{number}"

        if not robots_allowed(url):
            print("ROBOTS BLOCKED:", url)
            break

        await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(1500)

        links = await page.locator(
            'a[href*="/en/alert-recall/"]'
        ).evaluate_all(
            "(els) => els.map(a => ({url:a.href,title:a.innerText.trim()}))"
        )

        for item in links:
            if item["url"]:
                records.append({
                    "source": source,
                    "url": item["url"],
                    "title": clean(item["title"]),
                    "listing_text": "",
                    "media_urls": [],
                })

        print(source, "listing page", number + 1, "- links:", len(links))
        await asyncio.sleep(REQUEST_DELAY_SECONDS)

    return records


async def collect_eu(page, site, source):
    records = []
    url = site["start_urls"][0]

    if not robots_allowed(url):
        print("ROBOTS BLOCKED:", url)
        return records

    await page.goto(url, wait_until="domcontentloaded", timeout=60000)

    try:
        await page.locator("ecl-content-block").first.wait_for(
            state="visible", timeout=20000
        )
    except Exception:
        print("EU ALERT CARDS DID NOT LOAD.")
        return records

    for number in range(MAX_LISTING_PAGES):
        cards = page.locator("ecl-content-block")
        count = await cards.count()

        for index in range(count):
            card = cards.nth(index)
            text = await card.inner_text()
            images = await card.locator("img").evaluate_all(
                "(els) => els.map(i => i.src).filter(Boolean)"
            )

            alert_match = re.search(r"SR/\d+/\d+", text)
            alert_number = alert_match.group(0) if alert_match else ""

            if not alert_number:
                continue

            # EU cards contain the notice information directly.
            # The fragment makes each alert URL uniquely identifiable.
            records.append({
                "source": source,
                "url": url + "#" + alert_number,
                "title": alert_number,
                "listing_text": clean(text),
                "media_urls": images,
            })

        print(source, "listing page", number + 1, "- cards:", count)

        if number + 1 >= MAX_LISTING_PAGES:
            break

        next_link = page.locator(
            'ecl-pagination a[aria-label="Go to next page"]'
        )

        if await next_link.count() == 0:
            break

        if not await next_link.is_visible():
            break

        await next_link.click()
        await page.wait_for_timeout(2000)
        await asyncio.sleep(REQUEST_DELAY_SECONDS)

    return records


async def collect_cpsc(page, site, source):
    records = []
    base_url = site["start_urls"][0].rstrip("/")

    for number in range(MAX_LISTING_PAGES):
        url = f"{base_url}?page={number}"

        if not robots_allowed(url):
            print("ROBOTS BLOCKED:", url)
            break

        await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(2000)

        links = await page.locator(
            'main a[href*="/Recalls/"]'
        ).evaluate_all("""
            els => els.map(a => ({
                url: a.href,
                title: a.innerText.trim()
            })).filter(x =>
                /\/Recalls\/\d{4}\//.test(new URL(x.url).pathname)
            )
        """)

        for item in links:
            if item["url"]:
                records.append({
                    "source": source,
                    "url": item["url"],
                    "title": clean(item["title"]),
                    "listing_text": "",
                    "media_urls": [],
                })

        print(source, "listing page", number + 1, "- links:", len(links))
        await asyncio.sleep(REQUEST_DELAY_SECONDS)

    return records


async def collect_detail(page, record, source_type):
    if source_type == "eu":
        return record["listing_text"], record["media_urls"]

    url = record["url"]

    if not robots_allowed(url):
        print("ROBOTS BLOCKED DETAIL:", url)
        return None, []

    try:
        response = await page.goto(
            url, wait_until="domcontentloaded", timeout=60000
        )

        if not response or response.status != 200:
            print("DETAIL HTTP ERROR:", url)
            return None, []

        await page.wait_for_timeout(1200)

        if source_type == "uk":
            content = page.locator("main")
            text = await content.inner_text()

            # Keep only the actual notice content, not site navigation.
            images = await content.locator("img").evaluate_all(
                "(els) => els.map(i => i.src).filter(Boolean)"
            )

            # PDF links are retained as candidates, but robots checks
            # still apply before any download.
            pdfs = await content.locator(
                'a[href*=".pdf"]'
            ).evaluate_all("(els) => els.map(a => a.href)")

            media_urls = images + pdfs

        elif source_type == "cpsc":
            content = page.locator("main")
            text = await content.inner_text()

            # Remove the related-recalls section from this notice text.
            text = re.split(
                r"\\bRelated Recalls\\b", text, maxsplit=1,
                flags=re.IGNORECASE
            )[0]

            # Only the current recall's primary product gallery.
            gallery = page.locator(
                "#flexslider-1.optionset-recall-gallery"
            )
            images = await gallery.locator("img").evaluate_all(
                "(els) => els.map(i => i.currentSrc || i.src).filter(Boolean)"
            )
            media_urls = images

        else:
            content = page.locator("main")
            text = await content.inner_text()

            images = await content.locator("img").evaluate_all(
                "(els) => els.map(i => i.src).filter(Boolean)"
            )

            # Remove common decorative government assets.
            images = [
                image for image in images
                if not any(term in image.lower() for term in [
                    "logo", "sig-blk", "wmms-blk", "favicon"
                ])
            ]
            media_urls = images

        return clean(text), list(dict.fromkeys(media_urls))

    except Exception as exc:
        print("DETAIL ERROR:", url, str(exc)[:150])
        return None, []



def write_csv(path, rows):
    if not rows:
        print("No rows to write:", path.name)
        return

    fields = list(dict.fromkeys(
        key for row in rows for key in row.keys()
    ))

    with path.open("w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)

    print("CSV SAVED:", path, "- rows:", len(rows))


async def main():
    all_records = []
    all_media = []
    run_id = time.strftime("%Y%m%d_%H%M%S")
    previous_run_id = "20261213_011724"

    source_types = {
        "EU Safety Gate": "eu",
        "UK OPSS": "uk",
        "Health Canada": "canada",
        "US CPSC": "cpsc",
    }

    def read_checkpoint(path):
        if not path.exists():
            return []
        with path.open("r", newline="", encoding="utf-8-sig") as file:
            return list(csv.DictReader(file))

    saved_records = {}
    saved_media = {}

    for source in source_types:
        source_key = re.sub(
            r"[^a-z0-9]+", "_", source.lower()
        ).strip("_")

        recall_path = RAW_DIR / (
            f"checkpoint_recalls_{source_key}_{previous_run_id}.csv"
        )
        media_path = RAW_DIR / (
            f"checkpoint_media_{source_key}_{previous_run_id}.csv"
        )

        saved_records[source] = read_checkpoint(recall_path)
        saved_media[source] = read_checkpoint(media_path)

        all_records.extend(saved_records[source])
        all_media.extend(saved_media[source])

        print(
            "RESUME CHECK:", source,
            "| saved records:", len(saved_records[source]),
            "| saved media rows:", len(saved_media[source])
        )

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(headless=True)
        page = await browser.new_page(user_agent=USER_AGENT)

        for site in SITES:
            source = site["name"]
            source_type = source_types.get(source)

            if not source_type:
                print("UNKNOWN SOURCE - skipped:", source)
                continue

            print("\n" + "=" * 60)
            print("RESUMING SOURCE:", source)

            limits = SOURCE_LIMITS[source]
            global MAX_LISTING_PAGES, MAX_RECORDS_PER_SOURCE
            MAX_LISTING_PAGES = limits["pages"]
            MAX_RECORDS_PER_SOURCE = limits["records"]

            target = limits["records"]
            source_records = saved_records[source]
            source_media = saved_media[source]

            print("PAGE LIMIT:", MAX_LISTING_PAGES)
            print("TARGET RECORDS:", target)
            print("ALREADY SAVED:", len(source_records))

            if len(source_records) >= target:
                print("TARGET ALREADY COMPLETE - skipping:", source)
                continue

            existing_ids = {
                row["record_id"] for row in source_records
            }
            new_records = []
            new_media = []

            try:
                if source_type == "eu":
                    records = await collect_eu(page, site, source)
                elif source_type == "uk":
                    records = await collect_uk(page, site, source)
                elif source_type == "canada":
                    records = await collect_canada(page, site, source)
                else:
                    records = await collect_cpsc(page, site, source)

                unique = {}
                for record in records:
                    unique[record["url"]] = record

                records = list(unique.values())
                print("UNIQUE LISTING CANDIDATES:", len(records))

                for record in records:
                    if len(source_records) + len(new_records) >= target:
                        break

                    record_id = stable_id(
                        source + "|" + record["url"]
                    )

                    if record_id in existing_ids:
                        continue

                    text, media_urls = await collect_detail(
                        page, record, source_type
                    )

                    if text is None:
                        continue

                    media_count = 0

                    for media_url in media_urls:
                        media = download_media(
                            media_url, record_id, source
                        )
                        if media:
                            new_media.append(media)
                            media_count += 1

                    notice_id = extract_notice_id(
                        record["title"], source, record["url"]
                    )

                    row = {
                        "record_id": record_id,
                        "source": source,
                        "notice_id": notice_id,
                        "title": record["title"],
                        "source_url": record["url"],
                        "notice_text": text,
                        "media_count": media_count,
                        "crawled_at": time.strftime(
                            "%Y-%m-%dT%H:%M:%S"
                        ),
                    }

                    new_records.append(row)
                    existing_ids.add(record_id)

                    print(
                        "COLLECTED:", record["title"][:90],
                        "| source total:",
                        len(source_records) + len(new_records),
                        "| media:", media_count
                    )

                    if len(new_records) % 25 == 0:
                        write_csv(
                            RAW_DIR / (
                                f"checkpoint_recalls_{source_key}_{run_id}.csv"
                            ),
                            source_records + new_records
                        )
                        write_csv(
                            RAW_DIR / (
                                f"checkpoint_media_{source_key}_{run_id}.csv"
                            ),
                            source_media + new_media
                        )

                    await asyncio.sleep(REQUEST_DELAY_SECONDS)

                all_media.extend(new_media)
                all_records.extend(new_records)

                write_csv(
                    RAW_DIR / (
                        f"checkpoint_recalls_{source_key}_{run_id}.csv"
                    ),
                    source_records + new_records
                )
                write_csv(
                    RAW_DIR / (
                        f"checkpoint_media_{source_key}_{run_id}.csv"
                    ),
                    source_media + new_media
                )

                print(
                    "SOURCE COMPLETE:", source,
                    "| total saved:", len(source_records) + len(new_records),
                    "| target:", target
                )

            except Exception as exc:
                print("SOURCE ERROR:", source, str(exc)[:250])

                all_records.extend(new_records)
                all_media.extend(new_media)

                write_csv(
                    RAW_DIR / (
                        f"checkpoint_recalls_{source_key}_{run_id}.csv"
                    ),
                    source_records + new_records
                )
                write_csv(
                    RAW_DIR / (
                        f"checkpoint_media_{source_key}_{run_id}.csv"
                    ),
                    source_media + new_media
                )

        await browser.close()

    write_csv(RAW_DIR / f"recalls_{run_id}.csv", all_records)
    write_csv(RAW_DIR / f"media_{run_id}.csv", all_media)

    print("\n========== RESUMED CRAWL SUMMARY ==========")
    print("Recall records:", len(all_records))
    print("Media files:", len(all_media))




if __name__ == "__main__":
    asyncio.run(main())
