# K8s Pod 资源调度系统

按 [docs/资源调度系统方案.md](docs/资源调度系统方案.md)（v5）实现。JDK 17 · Spring Boot 3.2.5 · Spring Cloud 2023.0.1 · Spring Cloud Alibaba 2023.0.1.0（Nacos 2.3）· OpenFeign · RocketMQ 5.x（gRPC SimpleConsumer）· PostgreSQL · Flyway。

## 快速开始（docker-compose 全套）

前置：Docker Desktop（建议分配 ≥ 6GB 内存）、Maven 3.9+、JDK 17 或 21。

```bash
./scripts/up.sh      # mvn package + docker compose up -d --build，等到 scheduler 主节点就绪
./scripts/demo.sh    # 模拟上游投递 9 个任务（正常 + 各类失败），等待结束后打印任务表、执行记录、资源池
./scripts/down.sh    # 停止；./scripts/down.sh -v 同时删除数据卷
```

| 组件 | 地址 |
|---|---|
| scheduler-1 / scheduler-2（主备） | http://localhost:18080 / http://localhost:18081 |
| Nacos 控制台（namespace `pod-scheduler`） | http://localhost:8848/nacos |
| PostgreSQL | `localhost:15432` sched/sched |
| RocketMQ Proxy (gRPC) | `localhost:8081` |
| OSS 模拟（S3 协议，adobe/s3mock） | http://localhost:19090 （bucket `videos`） |

compose 中的规模：manager × 3、executor-a（CPU，算法A）× 2、executor-b（CPU+GPU，算法B）× 2。executor 容器内同时运行 `algo-mock`（localhost:9000），模拟“同 Pod 内的算法容器”。

### 演示任务（`deploy/postgres/init-biz.sql`）

| taskId | 预期结果 |
|---|---|
| T1001 ~ T1005 | stage 1→2→3，COMPLETED |
| T2001-FAIL-ALGO-B | 算法B 失败 → `ALGO_FAILED`，GPU Pod 冻结 |
| T2002-STALL-ALGO-A | 算法A 进度停止 → `ALGO_STALLED`（演示环境 stall=60s），CPU Pod 冻结 |
| T2003-MISSING-OSS | OSS 上没有文件 → `OSS_LOAD_FAILED`；上传文件后可人工重提 |
| T9999-NOT-IN-BIZ | 业务表查不到 → `TASK_NOT_FOUND` |

algo-mock 的故障注入：taskId 中包含 `FAIL-ALGO-A/B`、`STALL-ALGO-A/B`、`SLOW-ALGO-A/B`（超时）、`CRASH-ALGO-A/B`（进程退出）。

### 常用接口

```bash
curl localhost:18080/scheduler/v1/leader                      # 当前主节点、epoch
curl localhost:18080/scheduler/v1/pools                       # 各资源池数量、冻结 Pod 明细
curl 'localhost:18080/scheduler/v1/tasks?status=FAILED'       # 失败任务列表
curl localhost:18080/scheduler/v1/tasks/T1001                 # 任务详情 + 执行记录
curl -XPOST localhost:18080/scheduler/v1/tasks/T2003-MISSING-OSS/resubmit   # 人工重提（主备都可调）
curl -XPOST localhost:18080/scheduler/v1/dev/tasks/T1001/publish            # 开发用：模拟上游投递 MQ
docker compose exec manager curl -s localhost:8080/agent/admin/state        # agent 现场
docker compose exec manager curl -s -XPOST localhost:8080/agent/admin/drain # 排空
```

## 工程结构

```
pod-scheduler/
├── pod-scheduler-server/
│   ├── scheduler-api/        SchedulerClient、ApiResult/ErrorCodes/FailType、Feign 公共配置（ErrorDecoder、Token 拦截器）
│   └── scheduler-server/     leader/ pool/ registry/ dispatch/ monitor/ task/ controller/ metrics/，Flyway V1__init.sql
├── pod-agent/
│   ├── pod-agent-api/        ManagerAgentClient、ExecutorAgentClient、DTO、PodState/PodRole/ResourceType
│   └── pod-agent-app/        core/（状态机、状态文件、Nacos 注册、启动恢复）manager/ executor/ admin/
├── algo-mock/                算法容器模拟（/health、/run、/status/{taskId}）
├── deploy/                   Dockerfile、agent 入口脚本、业务表初始化 SQL
├── docker-compose.yml
└── scripts/                  up.sh / demo.sh / down.sh
```

单元测试：`mvn test`（100 个用例，覆盖 PodPool、申请队列、分配循环、MQ 消费、manager 消失检测、选主、agent 状态机、启动恢复、超时/无进展/崩溃检测、ExecutorWaiter 等）。

## 与方案的对应与差异

已实现：数据库租约选主 + 10s 预热 + 只有主节点注册 Nacos；按资源池拆分 Nacos 服务 + 推送 / 10s 全量兜底；单线程 FIFO 分配 + Feign 异步下发 + 事件唤醒；MQ 只在有空闲 manager 时批量 receive、`changeInvisibleDuration` 延后；agent 本地锁 409 + 数据库 CAS；manager 流程（OSS 下载与申请执行 Pod 并行、视频大小回写、按大小计算下载时限）；executor 超时（按大小）/无进展/崩溃检测与冻结；RESERVED 按 manager 存活和 prepareDeadline 自动释放；DRAINED；manager / executor 代理重启恢复；manager 消失检测（事件 + 定时兜底）；人工重提；Micrometer 指标。

实现上的取舍：

- **数据访问用 Spring `JdbcClient`** 而不是 MyBatis-Plus：SQL 与方案原文一一对应，依赖更少。
- **Flyway 开启 `baseline-on-migrate`（baseline 0）**：业务表与调度表在同一个库时，Flyway 不会拒绝非空 schema。
- **OSS 使用 AWS SDK v2（S3 协议）**：兼容阿里云 OSS 的 S3 接口与本地模拟。方案中“分片并发下载 + 断点续传”在生产环境可替换为阿里云 OSS SDK 的 `DownloadFileRequest`（见 `OssLoader` 注释）。
- **本地演示的 OSS 用 adobe/s3mock**：MinIO 官方镜像已无法从 Docker Hub 拉取。
- **compose 中 agent 直连 PostgreSQL**（未部署 PgBouncer），连接池配置仍按 12.5（max 2、min-idle 0）。JDBC URL 保留了 `prepareThreshold=0`。
- 演示环境把 `ALGO_STALL` 调成 60s、算法状态轮询调成 2s，方便观察；生产默认值是 30m / 5s。
