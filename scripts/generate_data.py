"""
generate_data.py - 生成模拟电商用户行为数据

输出字段: user_id, event_type, item_id, timestamp
输出路径: data/raw/user_events_YYYYMMDD.csv
"""

import csv
import os
import random
from datetime import datetime, timedelta

# ---- 配置 ----
NUM_ROWS = 10000  # 生成行数
EVENT_TYPES = ["view", "click", "add_to_cart", "purchase", "search"]
NUM_USERS = 500  # 模拟用户数
NUM_ITEMS = 2000  # 模拟商品数
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")


def generate_events(date_str: str) -> str:
    """
    生成指定日期的用户行为数据并保存为 CSV。

    Args:
        date_str: 目标日期，格式 YYYYMMDD

    Returns:
        输出文件的绝对路径
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    output_path = os.path.join(OUTPUT_DIR, f"user_events_{date_str}.csv")

    # 设定当天的时间范围
    base_date = datetime.strptime(date_str, "%Y%m%d")
    next_date = base_date + timedelta(days=1)

    rows = []
    for _ in range(NUM_ROWS):
        user_id = f"U{random.randint(1, NUM_USERS):05d}"
        event_type = random.choice(EVENT_TYPES)
        item_id = f"I{random.randint(1, NUM_ITEMS):06d}"
        # 在当天 00:00 ~ 23:59:59 之间随机取一个时间戳
        ts = base_date + timedelta(
            seconds=random.randint(0, 86399)
        )
        rows.append([user_id, event_type, item_id, ts.strftime("%Y-%m-%d %H:%M:%S")])

    # 写入 CSV
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["user_id", "event_type", "item_id", "timestamp"])
        writer.writerows(rows)

    print(f"[generate_data] 已生成 {NUM_ROWS} 条数据 -> {output_path}")
    return os.path.abspath(output_path)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="生成模拟电商数据")
    parser.add_argument("--date", default=None, help="目标日期 YYYYMMDD，默认为昨天")
    args = parser.parse_args()

    date_str = args.date or (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")
    generate_events(date_str)
