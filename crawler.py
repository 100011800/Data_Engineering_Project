"""Polite, breadth-first Playwright crawler for three dynamic DiGA-related websites.

This is a crawler: it starts from seed pages, discovers links, queues eligible
same-site URLs, and visits them up to a configurable page limit.
"""
from __future__ import annotations

import asyncio
import csv
import json
import mimetypes
import os
import time
import urllib.robotparser
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse, urldefrag, urlunparse

import requests
from playwright.async_api import async_playwright

from config import (
    CRAWLED_AT, DATA_DIR, MEDIA_DIR, RAW_DIR, REQUEST_DELAY_SECONDS,
    RESPECT_ROBOTS_TXT, SITES, USER_AGENT, MAX_MEDIA_BYTES, MAX_MEDIA_PER_PAGE,
    NAVIGATION_TIMEOUT_MS, RUN_ID, clean, domain_of, ensure_dirs, save_csv, stable_id,
)

def normalize_url(url: str) -> str:
    """Remove fragments and common tracking parameters; retain meaningful query values."""
    url, _ = urldefrag(url)
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        return ""
    host = (parsed.hostname or "").lower()
    if not host:
        return ""
    # Drop common tracking parameters while preserving search/category parameters.
    from urllib.parse import parse_qsl, urlencode
    tracking = {"gclid", "fbclid", "utm_source", "utm_medium", "utm_campaign", "utm_term"}
    query = urlencode([(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True)
                       if k.lower() not in tracking])
    return urlunparse((parsed.scheme, parsed.netloc.lower(), parsed.path or "/", "", query, ""))

def is_allowed(url: str, site: dict) -> bool:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or (parsed.hostname or "").lower() != site["domain"]:
        return False
    prefixes = site.get("allowed_prefixes", [])
    return not prefixes or any(parsed.path.startswith(prefix) for prefix in prefixes)

class Robots:
    def __init__(self):
        self.parsers = {}

    def allowed(self, url: str) -> bool:
        if not RESPECT_ROBOTS_TXT:
            return True
        domain = domain_of(url)
        if domain not in self.parsers:
            parser = urllib.robotparser.RobotFileParser()
            parser.set_url(f"https://{domain}/robots.txt")
            try:
                parser.read()
            except Exception as exc:
                # Fail closed when robots.txt cannot be checked.
                print(f"Could not read robots.txt for {domain}; skipping this domain: {exc}")
                self.parsers[domain] = None
                return False
            self.parsers[domain] = parser
        parser = self.parsers[domain]
        return bool(parser and parser.can_fetch(USER_AGENT, url))

def parse_jsonld_applications(html: str, page_url: str, domain: str) -> list[dict]:
    """Extract SoftwareApplication JSON-LD when a page publishes it."""
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(html, "html.parser")
    results = []

    def walk(obj):
        if isinstance(obj, list):
            for item in obj:
                walk(item)
        elif isinstance(obj, dict):
            typ = obj.get("@type", "")
            types = typ if isinstance(typ, list) else [typ]
            if any(str(t).lower() in {"softwareapplication", "mobileapplication"} for t in types):
                rating = obj.get("aggregateRating") or {}
                offers = obj.get("offers") or {}
                if isinstance(offers, list):
                    offers = offers[0] if offers else {}
                publisher = obj.get("author") or obj.get("publisher") or {}
                if isinstance(publisher, dict):
                    publisher = publisher.get("name", "")
                results.append({
                    "app_key": stable_id(page_url),
                    "page_url": page_url,
                    "website_domain": domain,
                    "app_name": clean(obj.get("name")),
                    "category": clean(obj.get("applicationCategory") or obj.get("applicationSubCategory")),
                    "developer": clean(publisher),
                    "rating": clean(rating.get("ratingValue") if isinstance(rating, dict) else ""),
                    "rating_count": clean(rating.get("ratingCount") if isinstance(rating, dict) else ""),
                    "price": clean(offers.get("price") if isinstance(offers, dict) else ""),
                    "currency": clean(offers.get("priceCurrency") if isinstance(offers, dict) else ""),
                    "app_url": clean(obj.get("url") or page_url),
                })
            for value in obj.values():
                if isinstance(value, (dict, list)):
                    walk(value)

    for tag in soup.select('script[type="application/ld+json"]'):
        try:
            walk(json.loads(tag.string or tag.get_text()))
        except Exception:
            continue
    return results

def write_download(url: str, site_domain: str, page_url: str) -> dict | None:
    try:
        response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=20, stream=True)
        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "").split(";")[0].lower()
        if not content_type.startswith("image/"):
            return None
        chunks, total = [], 0
        for chunk in response.iter_content(64 * 1024):
            total += len(chunk)
            if total > MAX_MEDIA_BYTES:
                return None
            chunks.append(chunk)
        if not chunks:
            return None
        ext = mimetypes.guess_extension(content_type) or ".img"
        media_id = stable_id(url)
        filename = f"{site_domain}_{media_id}{ext}"
        path = MEDIA_DIR / filename
        path.write_bytes(b"".join(chunks))
        return {
            "media_id": media_id, "run_id": RUN_ID, "page_url": page_url,
            "media_url": url, "local_path": str(path),
            "hdfs_path": f"/project/crawl/media/{filename}", "media_type": content_type,
            "file_size_bytes": total,
        }
    except Exception as exc:
        print(f"Media skipped: {url} ({exc})")
        return None

async def crawl_site(browser, site: dict, robots: Robots):
    domain = site["domain"]
    context = await browser.new_context(
        user_agent=USER_AGENT, viewport={"width": 1365, "height": 900},
        locale="de-DE"
    )
    queue = deque((normalize_url(u), "", 0) for u in site["start_urls"])
    queued = {item[0] for item in queue if item[0]}
    visited = set()
    pages, links, media, apps = [], [], [], []
    while queue and len(visited) < site["max_pages"]:
        url, parent_url, depth = queue.popleft()
        if not url or url in visited or not is_allowed(url, site):
            continue
        if not robots.allowed(url):
            print(f"robots.txt disallows: {url}")
            continue
        visited.add(url)
        page = await context.new_page()
        status_code, html, title, description, h1, page_text = None, "", "", "", "", ""
        try:
            response = await page.goto(url, wait_until="domcontentloaded",
                                       timeout=NAVIGATION_TIMEOUT_MS)
            status_code = response.status if response else None
            # Allow JavaScript-rendered content and lazy-loaded links to appear.
            await page.wait_for_timeout(1500)
            for _ in range(2):
                await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                await page.wait_for_timeout(500)
            html = await page.content()
            title = clean(await page.title())
            description = clean(await page.locator('meta[name="description"]').get_attribute("content")
                                if await page.locator('meta[name="description"]').count() else "")
            h1 = clean(await page.locator("h1").first.inner_text()
                       if await page.locator("h1").count() else "")
            page_text = clean(await page.locator("body").inner_text())[:5000]

            canonical = await page.locator('link[rel="canonical"]').get_attribute("href") \
                if await page.locator('link[rel="canonical"]').count() else ""
            page_type = "detail" if depth > 0 else "seed"
            pages.append({
                "page_key": stable_id(url), "run_id": RUN_ID, "website": site["name"],
                "website_domain": domain, "url": url, "parent_url": parent_url,
                "depth": depth, "status_code": status_code, "title": title,
                "description": description, "h1": h1, "canonical_url": urljoin(url, canonical) if canonical else "",
                "page_text": page_text, "page_type": page_type,
                "crawled_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            })
            apps.extend(parse_jsonld_applications(html, url, domain))

            # Discover links from the rendered DOM, not from a fixed list of records.
            anchors = await page.locator("a[href]").evaluate_all(
                """els => els.map(a => ({href: a.href, text: (a.innerText || a.getAttribute('aria-label') || '').trim()}))"""
            )
            for anchor in anchors:
                target = normalize_url(anchor.get("href", ""))
                if not target:
                    continue
                internal = is_allowed(target, site)
                links.append({
                    "link_key": stable_id(url + "|" + target), "run_id": RUN_ID,
                    "source_url": url, "target_url": target,
                    "anchor_text": clean(anchor.get("text", ""))[:500],
                    "is_internal": int(internal),
                })
                if internal and target not in queued and target not in visited and depth < 8:
                    queued.add(target)
                    queue.append((target, url, depth + 1))

            image_urls = await page.locator("img").evaluate_all(
                """els => els.map(i => i.currentSrc || i.src || i.getAttribute('data-src')).filter(Boolean)"""
            )
            seen_images = set()
            for image_url in image_urls:
                image_url = normalize_url(urljoin(url, image_url))
                if image_url and image_url not in seen_images:
                    seen_images.add(image_url)
                    if len(seen_images) >= MAX_MEDIA_PER_PAGE:
                        break
                    item = await asyncio.to_thread(write_download, image_url, domain, url)
                    if item:
                        media.append(item)

            print(f"[{site['name']}] {len(visited)}/{site['max_pages']} {status_code} {url}")
        except Exception as exc:
            print(f"Page failed: {url} ({exc})")
            pages.append({
                "page_key": stable_id(url), "run_id": RUN_ID, "website": site["name"],
                "website_domain": domain, "url": url, "parent_url": parent_url,
                "depth": depth, "status_code": status_code or 0, "title": "",
                "description": "", "h1": "", "canonical_url": "", "page_text": "",
                "page_type": "failed", "crawled_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            })
        finally:
            await page.close()
        await asyncio.sleep(REQUEST_DELAY_SECONDS)

    await context.close()
    return pages, links, media, apps

async def main():
    ensure_dirs()
    robots = Robots()
    all_pages, all_links, all_media, all_apps = [], [], [], []
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        for site in SITES:
            result = await crawl_site(browser, site, robots)
            pages, links, media, apps = result
            all_pages += pages
            all_links += links
            all_media += media
            all_apps += apps
        await browser.close()

    run_row = [{
        "run_id": RUN_ID, "started_at": started,
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "pages_visited": len(all_pages), "links_discovered": len(all_links),
        "media_downloaded": len(all_media), "app_structured_records": len(all_apps),
        "status": "completed",
    }]
    save_csv("pages", all_pages)
    save_csv("links", all_links)
    save_csv("media", all_media)
    save_csv("apps", all_apps)
    save_csv("run", run_row)
    print("\nCRAWL SUMMARY")
    print("Page records:", len(all_pages))
    print("Discovered links:", len(all_links))
    print("Downloaded media files:", len(all_media))
    print("Structured app records:", len(all_apps))
    if len(all_pages) < 1000:
        print("NOTICE: Fewer than 1,000 pages were visited. Review site permissions,")
        print("robots.txt decisions, allowed paths and page limits before another run.")

if __name__ == "__main__":
    asyncio.run(main())
