#!/bin/bash
# PostgreSQL 容器启动时自动执行
# 创建 ecommerce 数据库并建表

set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    CREATE DATABASE ecommerce;
EOSQL

# 在 ecommerce 数据库中执行建表脚本
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname ecommerce -f /docker-entrypoint-initdb.d/create_tables.sql
