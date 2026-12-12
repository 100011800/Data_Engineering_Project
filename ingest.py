"""Load crawler CSV files from HDFS into MySQL/MariaDB."""
from __future__ import annotations

import glob
import os
import subprocess
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

CONTAINER = os.environ.get("HADOOP_CONTAINER", "spark-cluster-master-node-1")
HDFS_RAW = "/project/crawl/raw"
LOCAL_FROM_HDFS = Path(__file__).resolve().parent / "data" / "from_hdfs"
DB_URL = os.environ.get(
    "DATABASE_URL",
    "mysql+pymysql://root:CHANGE_ME@127.0.0.1:3306/diga_crawl_db?charset=utf8mb4"
)

LOCAL_FROM_HDFS.mkdir(parents=True, exist_ok=True)
container_dir = "/tmp/diga_crawl_from_hdfs"
subprocess.run(["docker", "exec", CONTAINER, "bash", "-lc",
                f"rm -rf {container_dir} && mkdir -p {container_dir} && "
                f"/usr/local/hadoop/bin/hdfs dfs -get {HDFS_RAW} {container_dir}/"],
               check=True)
subprocess.run(["docker", "cp", f"{CONTAINER}:{container_dir}/raw",
                str(LOCAL_FROM_HDFS)], check=True)

def read_kind(kind):
    paths = sorted(glob.glob(str(LOCAL_FROM_HDFS / "raw" / f"{kind}_*.csv")))
    if not paths:
        return pd.DataFrame()
    return pd.concat([pd.read_csv(p, dtype=str, keep_default_na=False) for p in paths],
                     ignore_index=True).drop_duplicates()

frames = {
    "crawl_run": read_kind("run"),
    "crawled_page": read_kind("pages"),
    "page_link": read_kind("links"),
    "media_asset": read_kind("media"),
    "app_listing": read_kind("apps"),
}
print("Rows read:", {name: len(df) for name, df in frames.items()})

engine = create_engine(DB_URL, pool_pre_ping=True)
with engine.begin() as conn:
    # Website dimension is populated from domains present in crawled pages.
    pages = frames["crawled_page"]
    if not pages.empty:
        for domain, group in pages.groupby("website_domain"):
            website_name = group.iloc[0].get("website", domain)
            conn.execute(text("""
                INSERT INTO website (name, domain) VALUES (:name, :domain)
                ON DUPLICATE KEY UPDATE name=VALUES(name)
            """), {"name": website_name, "domain": domain})

    for table, df in frames.items():
        if df.empty:
            continue
        # The schema must be created first using schema.sql.
        df.to_sql(table, conn, if_exists="append", index=False, method="multi",
                  chunksize=200)
    print("Ingestion finished.")
    for table in ["website", "crawl_run", "crawled_page", "page_link", "media_asset", "app_listing"]:
        count = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
        print(f"{table}: {count}")
