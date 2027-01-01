# gpu-sched-sim

![Go 1.22+](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)
![MySQL 8.0](https://img.shields.io/badge/MySQL-8.0-4479A1?style=flat-square&logo=mysql&logoColor=white)
![RabbitMQ 4](https://img.shields.io/badge/RabbitMQ-4-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![tests 53 passed](https://img.shields.io/badge/tests-53%20passed-brightgreen?style=flat-square)

gpu-sched-sim 是一个**单节点四卡共享 GPU 任务调度与执行监听原型**：Go API 负责状态机、四卡分配、随机退避、健康巡检、SSE 与指标，MySQL 8 保存唯一事实，RabbitMQ 承载分析消息和跨进程调度唤醒；分析消费端独立运行，原生 JavaScript 前端直接嵌入 Go 二进制。平台不执行真实 CUDA kernel，也不连接真实 GPU 节点 Agent。

![gpu-sched-sim 四卡共享节点浏览器界面](docs/screenshots/phase4-dashboard.png)

文档：[系统架构与实现说明](docs/v0.5-Go后端重建方案.md)

## 架构与核心机制

```text
浏览器（零构建原生 JS，go:embed）
       │  GET /api/state、SSE /api/events、任务/上报操作
       ▼
cmd/api ── scheduler：四卡分配/扩卡/防饥饿/重试堆/唤醒
   │  ├── health monitor：STALE / STALLED / 60s 未认领撤销
   │  ├── outbox relay：Publisher Confirms → RabbitMQ
   │  └── wake listener：RabbitMQ scheduler.wake → 容量 1 唤醒
   ▼
MySQL 8（唯一事实来源）
   ▲
   │ 事务内状态机、事件、占用、上报、健康、指标
cmd/analyzer ── 只读 AST / AI 估算与降级；提交分析结果后 Ack，再发布调度唤醒
```

GPU 0 只服务候选卡数集合恰为 `[1]` 的单卡任务，GPU 1–3 为通用池；运行中的任务不会被抢占或迁移。GPU 0 没有单卡需求时可以空闲。

### 核心机制与源码入口

| 机制 | 关键实现 | 源码入口 |
| --- | --- | --- |
| 锁序与状态机 | 写事务先取 `nodes` 资源池锁（仅分配器），再按 `tasks → task_attempts → device_occupancy → event_stream` 加锁；`event_stream` 在 COMMIT 前最后获取。11 个任务状态、显式事件号、条件更新。 | `internal/domain/task.go`、`internal/store/mysql/store.go`、`internal/store/mysql/attempts.go` |
| 四卡调度与重试堆 | 专用位先于通用池；通用池按最低可容纳卡数、同档单卡优先、`queue_no` 升序。最低需求满足后再给同轮尚未运行的任务扩卡；连续 3 批被越过触发防饥饿。重试使用 `container/heap` + `time.Timer`。 | `internal/store/mysql/allocation.go`、`internal/scheduler/` |
| Outbox 与唤醒 | Outbox 使用 Publisher Confirms；分析消息带 TTL 重试队列、DLX/DLQ。分析器提交 `WAITING` 后发布 `scheduler.wake`，API 侧容量 1 唤醒并进行低频恢复扫描。 | `internal/messaging/`、`cmd/analyzer/`、`cmd/api/` |
| AST/AI 降级 | 只读 AST 子进程只解析源码，不导入或执行用户代码；AI 客户端可注入超时与失败；静态、历史、默认方案自动降级并标记 `estimate_limited`。 | `internal/analysis/` |
| 上报幂等与 SSE | 四类信号共用 `(task_id, attempt, seq)` 幂等键与连续序号；runner、执行令牌、进度单调、健康与 60 秒未认领巡检均在事务内复核。`/api/state` 单事务返回快照与 cursor；SSE 优先 `Last-Event-ID` 并支持 `reset`。 | `internal/store/mysql/signals.go`、`internal/store/mysql/health.go`、`internal/httpapi/`、`internal/scheduler/` |

### 页面

原生 JS 前端位于 `web/static/`，由 `go:embed` 直接挂载到 `cmd/api`，无 npm 或打包器；覆盖草稿、文件上传、提交、取消、四卡占用与等待队列、SSE 实时事件、模拟执行端上报、指标和历次执行诊断。
Headless Chrome 端到端验证覆盖文件上传、重复上报、STALE 后恢复心跳、progress、运行中取消与延迟退出、指标与历史展开；无 console error、JS exception 或失败资源请求。

## 验证结果

全量验证使用真实 MySQL 8.0 与 RabbitMQ 4-management 容器：

| 验证项 | 结果 |
| --- | --- |
| 全量回归 | `go test -race ./... -count=1` → **53 passed**；Go 1.24.2 与 Go 1.22.12 `-tags netgo` 均全量通过；`docker compose config -q`、`go vet ./...` 通过。 |
| 四卡时间线与并发 | 固定 1.4s / 3.3s 退避：默认到期即触发 **18.3s / 27.4 GPU·秒**；250ms 对齐 **11.5s / 18.5s / 27.0 GPU·秒**。12 协程抢同一卡仅一个事务成功；Outbox 插入故障注入验证事务整体回滚。 |
| 消息链路与唤醒 | Outbox 发布失败重试、Publisher Confirms、TTL 重试队列、DLQ、重复投递去重；分析消息处理后提交 `WAITING`，通过 RabbitMQ 唤醒跨进程分配器。 |
| 9 项验收与浏览器端到端 | 9 项验收场景均有对应测试并通过；浏览器端到端覆盖文件上传、重复上报、心跳中断恢复、运行中取消延迟退出和进程组存活告警，控制台零 error、零 JS exception。 |

## 快速开始

环境：Docker、Go 1.22+；`cmd/analyzer` 的只读 AST 子进程依赖见目录树。仓库不需要 Node 构建步骤。

```bash
docker compose up -d
make migrate          # 嵌入迁移并补齐默认四卡节点
make run-api          # 终端 1，默认 :8000
make run-analyzer     # 终端 2
```

打开 <http://127.0.0.1:8000>；RabbitMQ 管理界面在 <http://127.0.0.1:15672>。

默认节点为 GPU 0 单卡专用位、GPU 1–3 通用池，每卡 24 GiB。迁移和 API 启动时都会幂等补齐默认节点；环境变量统一使用 `GPU_SCHED_SIM_` 前缀，MySQL 默认数据库与用户名、RabbitMQ 拓扑前缀均为 `gpu_sched_sim`，配置项见 [.env.example](.env.example)。

## 上报协议与指标口径

`POST /api/tasks/{id}/report` 统一接收四类信号：

```text
POST /api/tasks/{id}/report
{"kind":"start","attempt":1,"seq":1,"runner_id":"r1","execution_token":"..."}
{"kind":"heartbeat","attempt":1,"seq":2,"runner_id":"r1"}
{"kind":"progress","attempt":1,"seq":3,"runner_id":"r1","progress_step":120,"total_steps":1000}
{"kind":"exit","attempt":1,"seq":4,"runner_id":"r1","exit_code":1,"termination_reason":"process_group_exit","process_group_exited":true}
```

`seq` 每个 attempt 从 1 连续递增；完全相同重发返回当前快照，同号冲突、错 runner、旧 attempt 或错序返回 `409`。`start` 校验 `execution_token + attempt + ALLOCATED`；progress 步数单调不减；`exit` 仅在 `process_group_exited=true` 时还卡，`false` 保留占用并写进程组告警。健康阈值可配置：默认心跳建议 2s、无联系 12s 标 `STALE`、有联系但 15 分钟无新步数标 `STALLED`、`ALLOCATED` 60s 未认领自动撤销。

指标口径明确分离：

- **首次排队**：首次 `WAITING` → 首次 `ALLOCATED`。
- **退避 / 再排队**：失败确认 → 绝对 `retry_at`；`RETRY` 队列入口 → 下一次分卡，未分卡者单列已等待时长。
- **GPU·秒**：逐次占用区间 × 卡数；活动 attempt 按当前时刻计算并标记 `active`。
- **未启动任务**：没有获得过首次分配、或已分配但从未 `start` 的任务单独列入 `unstarted_tasks`。

主要接口：`POST /api/tasks`、`PUT /api/tasks/{id}/draft`、`POST /api/tasks/{id}/submit`、`POST /api/tasks/{id}/cancel`、`POST /api/tasks/{id}/report`、`GET /api/state`、`GET /api/tasks/{id}`、`GET /api/events`、`GET /api/metrics`。

## 目录

```text
.
├── cmd/
│   ├── api/                  # HTTP/SSE、调度器、健康巡检、outbox 中继、唤醒监听、嵌入前端
│   ├── analyzer/             # RabbitMQ 分析消费端，AST/AI 估算与降级
│   └── migrate/              # 数据库迁移与默认节点初始化
├── internal/
│   ├── domain/               # 11 状态、attempt、资源方案
│   ├── store/mysql/          # 锁序、四卡分配、上报、健康、指标
│   ├── scheduler/            # 四卡分配器、防饥饿、重试堆与定时器
│   ├── messaging/            # 拓扑、Publisher Confirms、中继、消费端、调度唤醒
│   ├── analysis/             # AST、AI 客户端、估算与降级
│   │   └── python_ast.py     # 只读 AST 子进程（Python 3）
│   ├── health/               # STALE / STALLED / 未认领巡检
│   └── httpapi/              # REST、上报、state、SSE、metrics
├── web/static/               # 零构建原生 JS 前端
├── test/                     # Go 集成与验收（phase1–4 + support）
├── docs/                     # 架构文档、测试报告、截图
├── docker-compose.yml
├── Makefile
├── .env.example
├── go.mod
└── go.sum
```

## 当前边界

- 单节点四卡；没有节点注册 API、跨节点调度、节点失联接管、真实节点 Agent 或真实 GPU 进程组核查。`process_group_exited` 由执行端自报，服务端只能按上报快照执行。
- 默认按单实例运行；没有多实例 leader、鉴权、TLS 或高可用协议。同一资源池的分卡由 `nodes` 行锁串行化。
- SSE 是 MySQL 提交事件上的短轮询推送，不是跨实例 pub/sub；重连按 `event_id` 补读，前端每 5 秒轮询快照作为断线兜底。
- 健康/超时阈值可调，但不会自动杀进程；STALE/STALLED 只更新健康标记并告警。
- 显存估算基于 AST、配置、AI 辅助字段与历史启发式，不执行真实训练，不声称显存误差或吞吐指标。
