"""
load_to_db.py - 将聚合结果写入 PostgreSQL

读取 data/processed/ 下的 CSV 聚合文件，
写入 ecommerce 数据库的 daily_dau 和 daily_event_stats 表。
"""

from __future__ import annotations

import csv
import glob
import os

import psycopg2

# ---- 数据库连接参数（从环境变量读取，Docker Compose 已注入） ----
DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", 5432)),
    "user": os.getenv("PG_USER", "airflow"),
    "password": os.getenv("PG_PASSWORD", "airflow"),
    "dbname": os.getenv("PG_DATABASE", "ecommerce"),
}

PROCESSED_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "processed")


def _read_csv_files(pattern: str) -> list[dict]:
    """
    读取 CSV 文件并合并为字典列表。
    支持两种格式：
      - 目录模式 (Spark): pattern 为 part-*.csv 的 glob
      - 扁平文件 (pandas): pattern 指向单个 .csv 文件
    """
    rows = []
    for path in glob.glob(pattern):
        if not path.endswith(".csv"):
            continue
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                rows.append(row)
    return rows


def _resolve_csv(date_str: str, prefix: str) -> list[dict]:
    """尝试两种路径格式读取 CSV：Spark 目录格式 → pandas 扁平文件。"""
    # Spark 输出: data/processed/dau_YYYYMMDD/part-*.csv
    directory_pattern = os.path.join(PROCESSED_DIR, f"{prefix}_{date_str}", "part-*.csv")
    rows = _read_csv_files(directory_pattern)
    if rows:
        return rows
    # pandas 输出: data/processed/dau_YYYYMMDD.csv
    flat_file = os.path.join(PROCESSED_DIR, f"{prefix}_{date_str}.csv")
    return _read_csv_files(flat_file)


def load(date_str: str) -> None:
    """
    将指定日期的聚合结果加载到 PostgreSQL。

    Args:
        date_str: 数据日期，格式 YYYYMMDD
    """
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    # ---- 1. 写入 DAU ----
    dau_rows = _resolve_csv(date_str, "dau")
    for row in dau_rows:
        cur.execute(
            """
            INSERT INTO daily_dau (event_date, dau)
            VALUES (%s, %s)
            ON CONFLICT (event_date) DO UPDATE SET dau = EXCLUDED.dau
            """,
            (row["event_date"], int(row["dau"])),
        )

    # ---- 2. 写入 Event Stats ----
    event_rows = _resolve_csv(date_str, "event_stats")
    for row in event_rows:
        cur.execute(
            """
            INSERT INTO daily_event_stats (event_date, event_type, event_count)
            VALUES (%s, %s, %s)
            ON CONFLICT (event_date, event_type)
            DO UPDATE SET event_count = EXCLUDED.event_count
            """,
            (row["event_date"], row["event_type"], int(row["event_count"])),
        )

    conn.commit()
    cur.close()
    conn.close()

    print(f"[load_to_db] DAU: {len(dau_rows)} 行, EventStats: {len(event_rows)} 行 写入完成")


if __name__ == "__main__":
    import argparse
    from datetime import datetime, timedelta

    parser = argparse.ArgumentParser(description="聚合结果写入 PostgreSQL")
    parser.add_argument("--date", default=None, help="数据日期 YYYYMMDD，默认为昨天")
    args = parser.parse_args()

    date_str = args.date or (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")
    load(date_str)
