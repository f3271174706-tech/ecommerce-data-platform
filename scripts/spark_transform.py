"""
spark_transform.py - 数据清洗与聚合统计

功能:
  1. 读取 data/raw/ 下的 CSV
  2. 去重、过滤无效记录
  3. 统计每日 DAU（独立用户数）
  4. 统计各 event_type 的发生次数
  5. 结果输出到 data/processed/

优先使用 PySpark；若 Java 未安装则自动降级为 pandas。
"""

import os

INPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "processed")


def _has_pyspark() -> bool:
    """检测 PySpark + Java 是否可用。"""
    try:
        from pyspark.sql import SparkSession  # noqa: F401
        import subprocess
        result = subprocess.run(["java", "-version"], capture_output=True)
        return result.returncode == 0
    except Exception:
        return False


def _transform_pyspark(date_str: str) -> dict:
    """使用 PySpark 执行清洗和聚合。"""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    input_path = os.path.join(INPUT_DIR, f"user_events_{date_str}.csv")
    dau_path = os.path.join(OUTPUT_DIR, f"dau_{date_str}.csv")
    event_stats_path = os.path.join(OUTPUT_DIR, f"event_stats_{date_str}.csv")

    spark = (
        SparkSession.builder
        .appName("EcommerceTransform")
        .master("local[*]")
        .getOrCreate()
    )

    # 读取 CSV
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)

    # 清洗：去重、过滤空值
    df_clean = df.dropDuplicates().dropna(subset=["user_id", "event_type"])
    df_clean = df_clean.withColumn("event_date", F.to_date("timestamp"))

    # 每日 DAU
    dau_df = df_clean.groupBy("event_date").agg(F.countDistinct("user_id").alias("dau"))
    dau_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(dau_path)

    # 各 event_type 数量
    event_stats_df = df_clean.groupBy("event_date", "event_type").agg(F.count("*").alias("event_count"))
    event_stats_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(event_stats_path)

    spark.stop()
    return {"dau_path": dau_path, "event_stats_path": event_stats_path}


def _transform_pandas(date_str: str) -> dict:
    """降级方案：使用 pandas 执行相同的清洗和聚合逻辑。"""
    import pandas as pd

    input_path = os.path.join(INPUT_DIR, f"user_events_{date_str}.csv")
    dau_path = os.path.join(OUTPUT_DIR, f"dau_{date_str}.csv")
    event_stats_path = os.path.join(OUTPUT_DIR, f"event_stats_{date_str}.csv")

    # 读取 CSV
    df = pd.read_csv(input_path)

    # 清洗：去重、过滤空值
    df_clean = df.drop_duplicates().dropna(subset=["user_id", "event_type"])
    df_clean["event_date"] = pd.to_datetime(df_clean["timestamp"]).dt.date

    # 每日 DAU
    dau_df = df_clean.groupby("event_date")["user_id"].nunique().reset_index(name="dau")
    dau_df.to_csv(dau_path, index=False)

    # 各 event_type 数量
    event_stats_df = (
        df_clean.groupby(["event_date", "event_type"])
        .size()
        .reset_index(name="event_count")
    )
    event_stats_df.to_csv(event_stats_path, index=False)

    return {"dau_path": dau_path, "event_stats_path": event_stats_path}


def transform(date_str: str) -> dict:
    """
    读取指定日期的 CSV，执行清洗和聚合。
    自动选择 PySpark 或 pandas 作为执行引擎。

    Args:
        date_str: 数据日期，格式 YYYYMMDD

    Returns:
        {"dau_path": ..., "event_stats_path": ...} 两个输出文件路径
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    if _has_pyspark():
        print("[spark_transform] 使用 PySpark 引擎")
        result = _transform_pyspark(date_str)
    else:
        print("[spark_transform] Java 未安装，降级使用 pandas 引擎")
        result = _transform_pandas(date_str)

    print(f"[spark_transform] DAU -> {result['dau_path']}")
    print(f"[spark_transform] EventStats -> {result['event_stats_path']}")
    return result


if __name__ == "__main__":
    import argparse
    from datetime import datetime, timedelta

    parser = argparse.ArgumentParser(description="数据清洗与聚合")
    parser.add_argument("--date", default=None, help="数据日期 YYYYMMDD，默认为昨天")
    args = parser.parse_args()

    date_str = args.date or (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")
    transform(date_str)
