-- 调度任务表（方案 5.1）
CREATE TABLE sched_task (
  id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  task_id          VARCHAR(64)   NOT NULL,
  oss_path         VARCHAR(512),
  input_size_bytes BIGINT,
  stage            SMALLINT      NOT NULL DEFAULT 1 CHECK (stage IN (1, 2, 3)),
  status           VARCHAR(16)   NOT NULL CHECK (status IN ('WAITING', 'RUNNING', 'FAILED', 'COMPLETED')),
  manager_pod      VARCHAR(128),
  manager_ip       VARCHAR(64),
  executor_pod     VARCHAR(128),
  executor_ip      VARCHAR(64),
  executor_node    VARCHAR(128),
  fail_stage       SMALLINT,
  fail_type        VARCHAR(32),
  fail_reason      VARCHAR(2048),
  failed_at        TIMESTAMPTZ,
  resubmit_count   INT           NOT NULL DEFAULT 0,
  started_at       TIMESTAMPTZ,
  finished_at      TIMESTAMPTZ,
  created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
  CONSTRAINT uk_sched_task_task_id UNIQUE (task_id)
);
CREATE INDEX idx_sched_task_status_updated ON sched_task (status, updated_at);
COMMENT ON COLUMN sched_task.stage IS '1未处理 2算法A完成 3算法B完成';
COMMENT ON COLUMN sched_task.oss_path IS '首次消费时从业务表复制；业务表查不到时为空（TASK_NOT_FOUND）';
COMMENT ON COLUMN sched_task.input_size_bytes IS '视频总大小，manager 从 OSS 获取后回写，用于计算超时';
COMMENT ON COLUMN sched_task.fail_type IS 'ALGO_FAILED/ALGO_TIMEOUT/ALGO_STALLED/ALGO_CRASHED/AGENT_RESTARTED/STAGE_UPDATE_FAILED/EXECUTOR_LOST/MANAGER_LOST/OSS_LOAD_FAILED/TASK_NOT_FOUND/AGENT_ERROR';

-- 执行记录：每次占用执行 Pod 一条，用于失败复盘和超时参数校准
CREATE TABLE sched_task_exec_record (
  id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  task_id          VARCHAR(64)   NOT NULL,
  stage            SMALLINT      NOT NULL,
  pod_name         VARCHAR(128)  NOT NULL,
  pod_ip           VARCHAR(64)   NOT NULL,
  node_name        VARCHAR(128),
  boot_id          VARCHAR(64),
  manager_pod      VARCHAR(128),
  input_size_bytes BIGINT,
  timeout_sec      INT,
  start_time       TIMESTAMPTZ   NOT NULL,
  end_time         TIMESTAMPTZ,
  result           VARCHAR(16)   NOT NULL CHECK (result IN ('RUNNING', 'SUCCESS', 'FAILED')),
  fail_type        VARCHAR(32),
  fail_reason      VARCHAR(2048),
  log_path         VARCHAR(512)
);
CREATE INDEX idx_exec_record_task ON sched_task_exec_record (task_id);
CREATE INDEX idx_exec_record_pod  ON sched_task_exec_record (pod_name);

-- 选主（方案 2.3）
CREATE TABLE sched_leader (
  name       VARCHAR(64)  PRIMARY KEY,
  holder     VARCHAR(128) NOT NULL,
  epoch      BIGINT       NOT NULL,
  expire_at  TIMESTAMPTZ  NOT NULL
);
INSERT INTO sched_leader VALUES ('scheduler', 'none', 0, now());
