# Changes from the uploaded scraper project

- Replaced `diga_scraper.py` and `stores_scraper.py` with one Playwright-based breadth-first crawler.
- The crawler starts from three configured domains and follows discovered same-domain links.
- Added explicit crawl evidence: parent URL, crawl depth, status code, discovered links, and run summary.
- Added image download records and HDFS media paths.
- Replaced the old app/review-oriented schema with crawl-oriented tables while retaining optional structured app metadata.
- Updated the HDFS container name to `spark-cluster-master-node-1`, matching the container confirmed in the setup conversation.
- Kept the requirement for at least five tables (six are defined) and seven SQL queries.
- The crawler target is 350 pages per site (up to 1,050 total); actual results must be verified and may be lower.
