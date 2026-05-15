-- ============================================================
-- ecommerce 数据库建表脚本
-- 由 init-ecommerce.sh 调用，在 ecommerce 数据库中执行
-- ============================================================

CREATE TABLE IF NOT EXISTS daily_dau (
    event_date  DATE        PRIMARY KEY,       -- 统计日期
    dau         INTEGER     NOT NULL,           -- 当日独立用户数
    updated_at  TIMESTAMP   DEFAULT NOW()       -- 记录更新时间
);

COMMENT ON TABLE  daily_dau         IS '每日活跃用户数（DAU）';
COMMENT ON COLUMN daily_dau.event_date IS '统计日期';
COMMENT ON COLUMN daily_dau.dau        IS '独立用户数';

CREATE TABLE IF NOT EXISTS daily_event_stats (
    event_date   DATE        NOT NULL,           -- 统计日期
    event_type   VARCHAR(32) NOT NULL,           -- 事件类型
    event_count  INTEGER     NOT NULL,           -- 事件发生次数
    updated_at   TIMESTAMP   DEFAULT NOW(),      -- 记录更新时间
    PRIMARY KEY (event_date, event_type)         -- 复合主键
);

COMMENT ON TABLE  daily_event_stats                IS '每日各事件类型统计';
COMMENT ON COLUMN daily_event_stats.event_date     IS '统计日期';
COMMENT ON COLUMN daily_event_stats.event_type     IS '事件类型 (view/click/add_to_cart/purchase/search)';
COMMENT ON COLUMN daily_event_stats.event_count    IS '事件发生次数';
