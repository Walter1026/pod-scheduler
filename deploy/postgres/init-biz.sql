-- 业务表（方案 5.2 用 biz_video_task(task_id, oss_path) 示意；真实表名/字段名可在 scheduler.task-source 中配置）
-- 只在 PostgreSQL 首次初始化数据目录时执行；sched_* 表由 scheduler-server 的 Flyway 创建
CREATE TABLE IF NOT EXISTS biz_video_task (
  task_id    VARCHAR(64) PRIMARY KEY,
  oss_path   VARCHAR(512) NOT NULL,
  title      VARCHAR(256),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO biz_video_task (task_id, oss_path, title) VALUES
  ('T1001',               's3://videos/T1001/',               '正常：2 个分片 5MB'),
  ('T1002',               's3://videos/T1002/',               '正常：4MB'),
  ('T1003',               's3://videos/T1003/',               '正常：3MB'),
  ('T1004',               's3://videos/T1004/',               '正常：2MB'),
  ('T1005',               's3://videos/T1005/',               '正常：2MB'),
  ('T2001-FAIL-ALGO-B',   's3://videos/T2001-FAIL-ALGO-B/',   '算法B 失败 -> ALGO_FAILED，GPU Pod 冻结'),
  ('T2002-STALL-ALGO-A',  's3://videos/T2002-STALL-ALGO-A/',  '算法A 卡住 -> ALGO_STALLED，CPU Pod 冻结'),
  ('T2003-MISSING-OSS',   's3://videos/T2003-MISSING-OSS/',   'OSS 上没有文件 -> OSS_LOAD_FAILED')
ON CONFLICT (task_id) DO NOTHING;
