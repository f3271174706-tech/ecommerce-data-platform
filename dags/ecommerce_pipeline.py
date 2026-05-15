"""
ecommerce_pipeline.py - 电商数据处理 DAG

每天凌晨 2:00 触发，按顺序执行：
  1. generate_data  -> 生成模拟数据 CSV
  2. spark_transform -> PySpark 清洗 & 聚合
  3. load_to_db     -> 聚合结果写入 PostgreSQL
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# ---- DAG 默认参数 ----
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# ---- 脚本路径（容器内挂载路径） ----
SCRIPTS_DIR = "/opt/airflow/scripts"

with DAG(
    dag_id="ecommerce_pipeline",
    default_args=default_args,
    description="每日电商数据处理流水线",
    schedule_interval="0 2 * * *",  # 每天凌晨 2 点
    start_date=datetime(2025, 1, 1),
    catchup=False,  # 不回填历史
    tags=["ecommerce", "big-data"],
) as dag:

    # ---- 任务 1：生成模拟数据 ----
    task_generate = BashOperator(
        task_id="generate_data",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "python generate_data.py --date {{ ds_nodash }}"
        ),
        doc_md="调用 generate_data.py 生成指定日期的用户行为 CSV。",
    )

    # ---- 任务 2：Spark 清洗 & 聚合 ----
    task_transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "spark-submit --master local[*] spark_transform.py --date {{ ds_nodash }}"
        ),
        doc_md="用 PySpark 读取原始 CSV，去重清洗后统计 DAU 和事件分布。",
    )

    # ---- 任务 3：加载到 PostgreSQL ----
    task_load = BashOperator(
        task_id="load_to_db",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "python load_to_db.py --date {{ ds_nodash }}"
        ),
        doc_md="将聚合结果 CSV 写入 PostgreSQL 的 daily_dau / daily_event_stats 表。",
    )

    # ---- 依赖关系：顺序执行 ----
    task_generate >> task_transform >> task_load
