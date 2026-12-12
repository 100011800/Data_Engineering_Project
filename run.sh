#!/usr/bin/env bash
# Crawl the configured sites and upload CSV/media outputs to the existing HDFS container.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
CONTAINER="${HADOOP_CONTAINER:-spark-cluster-master-node-1}"
cd "$PROJECT_DIR"

echo "=== crawl started: $(date -Is) ==="
python3 crawler.py

echo "=== upload CSV data to HDFS ==="
docker exec "$CONTAINER" bash -lc \
  'mkdir -p /tmp/diga_crawl_upload/raw /tmp/diga_crawl_upload/media /project/crawl/raw /project/crawl/media'
docker cp "$PROJECT_DIR/data/raw/." "$CONTAINER:/tmp/diga_crawl_upload/raw/"
if [ -d "$PROJECT_DIR/data/media" ]; then
  docker cp "$PROJECT_DIR/data/media/." "$CONTAINER:/tmp/diga_crawl_upload/media/"
fi

docker exec "$CONTAINER" bash -lc \
  '/usr/local/hadoop/bin/hdfs dfs -mkdir -p /project/crawl/raw /project/crawl/media'
docker exec "$CONTAINER" bash -lc \
  '/usr/local/hadoop/bin/hdfs dfs -put -f /tmp/diga_crawl_upload/raw/*.csv /project/crawl/raw/'
docker exec "$CONTAINER" bash -lc \
  'shopt -s nullglob; files=(/tmp/diga_crawl_upload/media/*); if ((${#files[@]})); then /usr/local/hadoop/bin/hdfs dfs -put -f "${files[@]}" /project/crawl/media/; fi'
docker exec "$CONTAINER" /usr/local/hadoop/bin/hdfs dfs -count /project/crawl/raw /project/crawl/media

echo "=== crawl and HDFS upload finished: $(date -Is) ==="
