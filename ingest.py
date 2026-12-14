
"""Load processed Global Product Recall datasets from HDFS into MySQL."""

import os
import re
import subprocess
import tempfile
from pathlib import Path

import pandas as pd
import pymysql

CONTAINER = "spark-cluster-master-node-1"
HDFS = "/usr/local/hadoop/bin/hdfs"
RECALLS_HDFS = "/global-recall/processed/recalls_clean"
MEDIA_HDFS = "/global-recall/processed/media_clean"

DB = {
    "unix_socket": "/var/run/mysqld/mysqld.sock",
    "user": "root",
    "database": "global_recall_db",
    "charset": "utf8mb4",
}

def clean(value):
    if value is None or pd.isna(value):
        return None
    value = str(value).strip()
    return value if value else None

def origin_from_text(value):
    if not value:
        return None
    match = re.search(
        r"Country of Origin\s*:?\s*([A-Za-z][A-Za-z ,'-]{1,60})",
        value,
        re.IGNORECASE,
    )
    if match:
        result = re.split(
            r"\s+(?:Product|Hazard|Risk|Measure type|Recall date|"
            r"Product category)\b",
            match.group(1),
            maxsplit=1,
            flags=re.IGNORECASE,
        )[0].strip(" ,.-")
        return result or None
    return None

def get_csv(container_path, local_path):
    subprocess.run(
        ["docker", "cp", f"{CONTAINER}:{container_path}", str(local_path)],
        check=True,
    )
    return pd.read_csv(local_path, dtype=str, keep_default_na=False, escapechar=chr(92))

def main():
    with tempfile.TemporaryDirectory(prefix="recall_ingest_") as temp:
        temp = Path(temp)
        remote = "/tmp/global_recall_ingest"

        subprocess.run(
            [
                "docker", "exec", CONTAINER, "bash", "-lc",
                f"rm -rf {remote} && mkdir -p {remote} && "
                f"{HDFS} dfs -cat {RECALLS_HDFS}/part-*.csv > {remote}/recalls.csv && "
                f"{HDFS} dfs -cat {MEDIA_HDFS}/part-*.csv > {remote}/media.csv",
            ],
            check=True,
        )

        subprocess.run(
            ["docker", "cp", f"{CONTAINER}:{remote}/recalls.csv",
             str(temp / "recalls.csv")],
            check=True,
        )
        subprocess.run(
            ["docker", "cp", f"{CONTAINER}:{remote}/media.csv",
             str(temp / "media.csv")],
            check=True,
        )

        recalls = pd.read_csv(
            temp / "recalls.csv",
            dtype=str,
            keep_default_na=False,
            engine="python",
            on_bad_lines="error",
            escapechar=chr(92),
        )
        media = pd.read_csv(
            temp / "media.csv",
            dtype=str,
            keep_default_na=False,
            engine="python",
            on_bad_lines="error",
            escapechar=chr(92),
        )

    print("Rows read:", len(recalls), "recalls;", len(media), "media")

    connection = pymysql.connect(**DB)
    counts = {
        "sources": 0, "products": 0, "brands": 0,
        "recalls": 0, "hazards": 0, "media": 0,
    }

    try:
        with connection.cursor() as cur:
            source_ids = {}
            for source in recalls["source"].drop_duplicates():
                source = clean(source)
                if not source:
                    continue
                cur.execute(
                    "INSERT INTO sources (source_name) VALUES (%s) "
                    "ON DUPLICATE KEY UPDATE source_id=LAST_INSERT_ID(source_id)",
                    (source,),
                )
                source_ids[source] = cur.lastrowid
                counts["sources"] += 1

            product_ids = {}
            brand_ids = {}

            for _, row in recalls.iterrows():
                record_id = clean(row.get("record_id"))
                source = clean(row.get("source"))
                if not record_id or source not in source_ids:
                    continue

                product_name = clean(row.get("product_name"))
                category = clean(row.get("product_category"))
                origin = origin_from_text(clean(row.get("notice_text")))

                product_id = None
                if product_name:
                    product_key = (product_name, category, origin)
                    if product_key not in product_ids:
                        cur.execute(
                            "SELECT product_id FROM products "
                            "WHERE product_name <=> %s "
                            "AND product_category <=> %s "
                            "AND country_of_origin <=> %s LIMIT 1",
                            product_key,
                        )
                        found = cur.fetchone()
                        if found:
                            product_ids[product_key] = found[0]
                        else:
                            cur.execute(
                                "INSERT INTO products "
                                "(product_name, product_category, country_of_origin) "
                                "VALUES (%s,%s,%s)",
                                product_key,
                            )
                            product_ids[product_key] = cur.lastrowid
                        counts["products"] += 1
                    product_id = product_ids[product_key]

                brand_name = clean(row.get("brand_name"))
                brand_id = None
                if brand_name:
                    if brand_name not in brand_ids:
                        cur.execute(
                            "INSERT IGNORE INTO brands (brand_name) VALUES (%s)",
                            (brand_name,),
                        )
                        cur.execute(
                            "SELECT brand_id FROM brands "
                            "WHERE brand_name=%s LIMIT 1",
                            (brand_name,),
                        )
                        found = cur.fetchone()
                        brand_ids[brand_name] = found[0] if found else None
                        counts["brands"] += 1
                    brand_id = brand_ids[brand_name]

                values = (
                    source_ids[source],
                    product_id,
                    brand_id,
                    clean(row.get("notice_id")),
                    clean(row.get("title")),
                    clean(row.get("source_url")),
                    clean(row.get("notice_text")),
                    clean(row.get("recall_date")),
                    clean(row.get("crawled_at")),
                    int(clean(row.get("actual_media_count"))
                        or clean(row.get("media_count")) or 0),
                    float(clean(row.get("completeness_score")) or 0),
                    int(str(row.get("has_media", "")).lower() == "true"),
                    record_id,
                )

                cur.execute(
                    """
                    INSERT INTO recalls
                    (source_id, product_id, brand_id, notice_id, title,
                     source_url, notice_text, recall_date, crawled_at,
                     media_count, completeness_score, has_media, record_id)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON DUPLICATE KEY UPDATE
                     source_id=VALUES(source_id),
                     product_id=VALUES(product_id),
                     brand_id=VALUES(brand_id),
                     notice_id=VALUES(notice_id),
                     title=VALUES(title),
                     source_url=VALUES(source_url),
                     notice_text=VALUES(notice_text),
                     recall_date=VALUES(recall_date),
                     crawled_at=VALUES(crawled_at),
                     media_count=VALUES(media_count),
                     completeness_score=VALUES(completeness_score),
                     has_media=VALUES(has_media)
                    """,
                    values,
                )
                counts["recalls"] += 1

                hazard = clean(row.get("hazard_description"))
                action = clean(row.get("corrective_action"))
                risk = clean(row.get("risk_level"))

                if hazard or action or risk:
                    cur.execute(
                        """
                        INSERT INTO hazards
                        (record_id, hazard_description, corrective_action, risk_level)
                        VALUES (%s,%s,%s,%s)
                        ON DUPLICATE KEY UPDATE
                         hazard_description=VALUES(hazard_description),
                         corrective_action=VALUES(corrective_action),
                         risk_level=VALUES(risk_level)
                        """,
                        (record_id, hazard, action, risk),
                    )
                    counts["hazards"] += 1

            for _, row in media.iterrows():
                media_id = clean(row.get("media_id"))
                record_id = clean(row.get("record_id"))
                if not media_id or not record_id:
                    continue

                cur.execute(
                    """
                    INSERT INTO media
                    (media_id, record_id, source, media_url, local_path,
                     media_type, file_size_bytes)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)
                    ON DUPLICATE KEY UPDATE
                     record_id=VALUES(record_id),
                     source=VALUES(source),
                     media_url=VALUES(media_url),
                     local_path=VALUES(local_path),
                     media_type=VALUES(media_type),
                     file_size_bytes=VALUES(file_size_bytes)
                    """,
                    (
                        media_id, record_id, clean(row.get("source")),
                        clean(row.get("media_url")),
                        clean(row.get("local_path")),
                        clean(row.get("media_type")),
                        int(clean(row.get("file_size_bytes")) or 0),
                    ),
                )
                counts["media"] += 1

        connection.commit()
        print("\nINGESTION COMPLETED")
        for table, count in counts.items():
            print(f"{table}: {count}")

    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


if __name__ == "__main__":
    main()
