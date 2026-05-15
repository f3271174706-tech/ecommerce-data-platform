#!/bin/bash
# PostgreSQL 容器启动时自动执行
# 创建 ecommerce 数据库并建表
# 文件名以 00- 开头确保在其他脚本之前执行

set -e

# ---- 1. 创建 ecommerce 数据库 ----
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    CREATE DATABASE ecommerce;
EOSQL

# ---- 2. 在 ecommerce 库中建表 ----
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname ecommerce <<-EOSQL

    -- 每日活跃用户数（DAU）
    CREATE TABLE IF NOT EXISTS daily_dau (
        event_date  DATE        PRIMARY KEY,
        dau         INTEGER     NOT NULL,
        updated_at  TIMESTAMP   DEFAULT NOW()
    );

    COMMENT ON TABLE  daily_dau         IS '每日活跃用户数（DAU）';
    COMMENT ON COLUMN daily_dau.event_date IS '统计日期';
    COMMENT ON COLUMN daily_dau.dau        IS '独立用户数';

    -- 每日各事件类型统计
    CREATE TABLE IF NOT EXISTS daily_event_stats (
        event_date   DATE        NOT NULL,
        event_type   VARCHAR(32) NOT NULL,
        event_count  INTEGER     NOT NULL,
        updated_at   TIMESTAMP   DEFAULT NOW(),
        PRIMARY KEY (event_date, event_type)
    );

    COMMENT ON TABLE  daily_event_stats                IS '每日各事件类型统计';
    COMMENT ON COLUMN daily_event_stats.event_date     IS '统计日期';
    COMMENT ON COLUMN daily_event_stats.event_type     IS '事件类型';
    COMMENT ON COLUMN daily_event_stats.event_count    IS '事件发生次数';

EOSQL

echo "[init] ecommerce 数据库和表创建完成"
