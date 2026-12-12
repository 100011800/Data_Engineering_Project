# DiGA Web-Crawling and HDFS Project

This project adapts the supplied DiGA/app-store data pipeline from **scraping-oriented collection** to **link-discovery web crawling**.

## What makes this a crawler?

The crawler starts from seed pages, renders each page with Playwright, discovers links in the rendered page, queues eligible same-domain URLs, and visits those URLs breadth-first. It records the visited page, the page it was discovered from, crawl depth, HTTP status, page metadata, outgoing links, and image media.

## Three configured website sources

1. BfArM DiGA directory: `diga.bfarm.de`
2. Google Play Germany: `play.google.com`
3. Apple App Store Germany: `apps.apple.com`

These are candidate sources retained from the supplied project theme. **Before running**, check the current terms of use, robots.txt, and permitted automated access for each source. The crawler respects robots.txt by default and has a delay between page visits. If a source disallows crawling or blocks access, do not bypass the restriction; replace it with an approved source and update `config.py`.

## Project requirements addressed

- Three website sources are configured.
- The crawler discovers and follows links rather than collecting only fixed search results.
- JavaScript-rendered pages are loaded with Playwright.
- A configurable page limit is set to 350 pages per site (up to 1,050 page visits in a full run).
- Image media is downloaded where accessible and permitted.
- CSV metadata and media are uploaded to HDFS.
- SQL schema contains six tables.
- `queries.sql` contains seven business/operational questions.

**Important:** A configured target is not proof of completion. The crawl must actually visit at least 1,000 pages successfully/record them, and media must actually be downloaded. The crawl summary and HDFS counts are the evidence. If robots.txt, site terms, page limits, or site behavior prevent 1,000 visits, use other approved dynamic sites rather than bypassing restrictions.

## 1. Install prerequisites

Use Python 3.10+ and install the dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
playwright install chromium
```

The existing Hadoop container must be running. This project defaults to the container name:

```text
spark-cluster-master-node-1
```

You can override it:

```bash
export HADOOP_CONTAINER=spark-cluster-master-node-1
```

## 2. Check site permissions and configure sources

Review `config.py`. For every source:
- Confirm automated crawling is allowed by its current terms and robots.txt.
- Keep the correct domain and allowed path prefixes.
- Set `MAX_PAGES_PER_SITE` only to a reasonable permitted limit.
- Keep the request delay respectful.

The crawler does not log in, bypass CAPTCHAs, defeat access controls, or evade rate limits.

## 3. Run a small test first

```bash
MAX_PAGES_PER_SITE=5 python crawler.py
```

Inspect the output in `data/raw/` and `data/media/`. Confirm that page records have real URLs, titles, status codes, and discovered links.

## 4. Run the full crawl

After the test and permissions review:

```bash
MAX_PAGES_PER_SITE=350 python crawler.py
```

The intended maximum is 350 visited URLs per site. The actual count may be lower. Check the printed `CRAWL SUMMARY`; the target is at least 1,000 page records in total.

## 5. Upload to HDFS

Make sure HDFS is out of safe mode and the NameNode is healthy before uploading:

```bash
docker exec spark-cluster-master-node-1 \
  /usr/local/hadoop/bin/hdfs dfsadmin -safemode get
```

Then:

```bash
bash run.sh
```

HDFS output paths:

```text
/project/crawl/raw
/project/crawl/media
```

Check:

```bash
docker exec spark-cluster-master-node-1 \
  /usr/local/hadoop/bin/hdfs dfs -ls -R /project/crawl
```

## 6. Create the database

Create a MySQL/MariaDB database and run:

```bash
mysql -u root -p < schema.sql
```

Set the database connection string. Replace the example password:

```bash
export DATABASE_URL='mysql+pymysql://root:YOUR_PASSWORD@127.0.0.1:3306/diga_crawl_db?charset=utf8mb4'
```

Install the ingestion dependencies (already in `requirements.txt`) and run:

```bash
python ingest.py
```

## 7. Run the seven SQL queries

```bash
mysql -u root -p diga_crawl_db < queries.sql
```

The seven queries analyze crawl coverage, depth, structured app metadata, link structure, media collection, and crawl success.

## Data outputs

- `pages_*.csv`: each visited page and its metadata
- `links_*.csv`: links discovered on visited pages
- `media_*.csv`: downloaded image metadata and HDFS paths
- `apps_*.csv`: app data found in SoftwareApplication JSON-LD, when published
- `run_*.csv`: crawl-run summary
- `data/media/`: downloaded image files

## Notes and limitations

- Some sites may render content differently, require consent, block automation, or publish no structured app metadata.
- App-store pages may not expose every rating, review, or app field to automated visitors. Missing values are left blank; they are not fabricated.
- This is a starter implementation. Validate selectors, page coverage, permitted access, and record counts with a small run before a full collection.
- The original uploaded `run.sh` referred to a container named `namenode`; this version uses the actual container name observed in your setup, `spark-cluster-master-node-1`.
