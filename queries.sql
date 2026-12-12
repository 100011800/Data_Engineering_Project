USE diga_crawl_db;

-- Q1. Which website contributed the most successfully visited pages?
SELECT website_domain, COUNT(*) AS pages_visited
FROM crawled_page
WHERE status_code BETWEEN 200 AND 299
GROUP BY website_domain
ORDER BY pages_visited DESC;

-- Q2. How many pages were discovered at each crawl depth?
SELECT depth, COUNT(*) AS page_count
FROM crawled_page
GROUP BY depth
ORDER BY depth;

-- Q3. Which websites expose the most app records through structured metadata?
SELECT website_domain, COUNT(*) AS structured_app_records
FROM app_listing
GROUP BY website_domain
ORDER BY structured_app_records DESC;

-- Q4. Which app categories appear most often in structured app metadata?
SELECT category, COUNT(*) AS app_count
FROM app_listing
WHERE category IS NOT NULL AND category <> ''
GROUP BY category
ORDER BY app_count DESC
LIMIT 20;

-- Q5. Which crawled pages contain the most outgoing internal links?
SELECT source_url, COUNT(*) AS internal_links
FROM page_link
WHERE is_internal = 1
GROUP BY source_url
ORDER BY internal_links DESC
LIMIT 20;

-- Q6. Which website provides the greatest amount of image media?
SELECT p.website_domain, COUNT(m.media_id) AS downloaded_images,
       ROUND(SUM(m.file_size_bytes) / 1024 / 1024, 2) AS media_size_mb
FROM media_asset m
JOIN crawled_page p ON p.url = m.page_url
GROUP BY p.website_domain
ORDER BY downloaded_images DESC;

-- Q7. What is the crawl success rate for each website?
SELECT website_domain,
       COUNT(*) AS attempted_pages,
       SUM(status_code BETWEEN 200 AND 299) AS successful_pages,
       ROUND(100 * SUM(status_code BETWEEN 200 AND 299) / COUNT(*), 2) AS success_pct
FROM crawled_page
GROUP BY website_domain
ORDER BY success_pct DESC;
