# FitGPU v0.5

![Go 1.22](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8.0-4479A1?style=flat-square&logo=mysql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![tests 53 passed](https://img.shields.io/badge/tests-53%20passed-brightgreen?style=flat-square)

FitGPU v0.5 是一个**单节点四卡共享 GPU 任务调度与执行监听原型**：Go API 负责状态机、四卡调度、随机退避、健康巡检、SSE 与指标；MySQL 8 是唯一事实来源；RabbitMQ 负责分析消息和跨进程调度唤醒；分析消费端在独立进程中运行；原生 JavaScript 前端直接嵌入 Go 二进制，**不需要前端构建工具**。

![FitGPU v0.5 四卡共享节点浏览器界面](docs/screenshots/phase4-dashboard.png)

> 四个逻辑 GPU：GPU 0 只给候选卡数为 `[1]` 的单卡任务，GPU 1–3 是通用池。GPU 0 没单卡需求时可以空闲；运行中的任务不会被抢占或迁移。平台不执行真实 CUDA kernel，也不连接真实 GPU 节点 Agent。

方案与验收记录：

- [v0.5 Go 后端重建方案](docs/v0.5-Go后端重建方案.md)
- [v0.5 测试报告（阶段 1–4）](docs/v0.5-测试报告.md)

## 快速开始

环境：Docker、Go 1.22+、Python 3（仅用于只读 AST 解析子进程）。仓库不需要 Node 构建步骤。

```bash
docker compose up -d
make migrate          # 嵌入迁移 + 幂等初始化默认四卡节点
make run-api          # 终端 1，默认 :8000
make run-analyzer     # 终端 2
```

打开 <http://127.0.0.1:8000>。RabbitMQ 管理界面在 <http://127.0.0.1:15672>。

`cmd/api` 启动时还会再次幂等执行默认节点初始化（`cmd/migrate` 也会），所以首次运行不需要手工写 SQL。默认节点是：

| GPU | 用途 | 显存 |
| --- | --- | --- |
| 0 | 单卡专用位（候选卡数集合恰为 `[1]` 的任务） | 24 GiB |
| 1–3 | 通用池 | 每卡 24 GiB |

配置见 [.env.example](.env.example)。健康阈值、设备显存/型号、重试退避单位、扫描间隔等均为环境变量。

## 架构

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
cmd/analyzer ── AST/AI 估算与降级；提交分析结果后 Ack，再发布调度唤醒
```

核心取舍：

- 11 个任务状态、显式事件号、`(task_id, attempt, seq)` 上报幂等键。
- 写事务统一锁序：`[resource-pool lock first] → tasks → task_attempts → device_occupancy → event_stream`；`event_stream` 在 COMMIT 前最后获取。
- 资源池锁是 `nodes` 行，只由分配器获取；释放/取消/巡检不逆序获取它。
- AST 子进程、AI HTTP 调用和 RabbitMQ 操作全部在数据库事务外执行。

## 执行端上报

统一入口：

```http
POST /api/tasks/{id}/report
Content-Type: application/json
```

四类信号共用 `(task_id, attempt, seq)` 幂等键；`seq` 每次 attempt 从 1 开始连续递增。旧 attempt、错误 runner、错序、内容冲突返回 `409`；完全相同重发返回当前任务快照并标 `idempotent=true`；`start` 还必须匹配 `execution_token` 且任务处于 `ALLOCATED`。

```json
{"kind":"start","attempt":1,"seq":1,"runner_id":"runner-1","execution_token":"..."}
```

```json
{"kind":"heartbeat","attempt":1,"seq":2,"runner_id":"runner-1"}
```

```json
{"kind":"progress","attempt":1,"seq":3,"runner_id":"runner-1","progress_step":120,"total_steps":1000}
```

```json
{"kind":"exit","attempt":1,"seq":4,"runner_id":"runner-1",
 "exit_code":1,"termination_reason":"process_group_exit",
 "failure_detail":{"signal":"SIGKILL"},"process_group_exited":true}
```

- `exit` 必须显式给出 `process_group_exited`。`false` 表示仅主进程退出、子进程仍存活，服务端保留 GPU、任务状态和 attempt，只写 `TASK_PROCESS_GROUP_ALIVE` 告警；只有 `true` 才做终态或 `STOPPING → CANCELLED` 的还卡事务。
- 普通 heartbeat 只刷新联系时间和健康状态，不逐条制造 SSE 事件。
- progress 步数必须单调不减；新步数刷新 `progress_at` 并清除 `STALLED`；心跳恢复只清 `STALE`。
- 脚本不报告步数时，页面显示“进度未知”，而不是伪造 0%。

## 健康、超时与巡检

默认值全部可配置：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `FITGPU_HEARTBEAT_INTERVAL` | `2s` | 前端/执行端心跳建议周期 |
| `FITGPU_HEALTH_STALE_AFTER` | `12s` | 认领后无联系达到该时长标 `STALE` |
| `FITGPU_HEALTH_STALLED_AFTER` | `15m` | 有联系但无新步数达到该时长标 `STALLED` |
| `FITGPU_UNCLAIMED_TIMEOUT` | `60s` | 分配后未认领自动撤销并转 `CANCELLED` |
| `FITGPU_HEALTH_CHECK_INTERVAL` | `1s` | 后台巡检周期 |

`STALE`/`STALLED` 只更新 `task_attempts.health` 并写健康事件，不改任务业务状态、不还卡、不改 attempt。60 秒未认领撤销在一个事务内完成条件复核、还卡、attempt/task 取消和事件写入；迟到的 `start` 会被拒绝。

## 接口摘要

| 方法与路径 | 用途 |
| --- | --- |
| `POST /api/tasks` | 创建草稿 |
| `PUT /api/tasks/{id}/draft` | 上传代码/配置 |
| `POST /api/tasks/{id}/submit` | 冻结草稿并提交分析，支持 `Idempotency-Key` |
| `POST /api/tasks/{id}/cancel` | 全状态取消；`RUNNING` 先进入 `STOPPING` 并保留卡 |
| `POST /api/tasks/{id}/report` | 统一执行端上报 |
| `GET /api/state` | 同一只读事务返回任务/设备快照与最新 `cursor` |
| `GET /api/tasks/{id}` | 任务详情、历次 attempt 诊断与最近事件（事件中的 token 脱敏） |
| `GET /api/events?task_id=...&after=...` | SSE；优先 `Last-Event-ID`，提交后按 `event_id` 推送，游标超前返回 `reset` |
| `GET /api/metrics` | 首次排队、退避、再排队、逐次 GPU·秒、未启动任务 |

## 调度与指标口径

- 专用位优先；通用池按“最低可容纳卡数 → 同档仅支持单卡任务优先 → `queue_no` 升序”。
- 先满足本轮可启动任务的最低卡数，有余卡再给**本轮已获最低卡、尚未运行**的任务扩卡；上一轮已运行任务不扩卡、不迁移。
- 连续 3 个分配批次被更大队号任务越过（含专用位）后，下一轮保护队号最小的兼容任务；凑不齐最低卡数时暂停新发通用卡。规格不兼容任务不触发保护、不阻挡兼容任务。
- 指标明确分开口径：
  - 首次排队：首次 `WAITING` → 首次 `ALLOCATED`；
  - 退避：失败确认 → 绝对 `retry_at`；
  - 再排队：`RETRY` 队列入口 → 下一次分卡（未分卡单列已等待时长）；
  - GPU·秒：逐次 `占用区间 × 卡数`，活动 attempt 以当前时刻计算并标记 `active`；
  - 没有进入过执行的任务（包括已分配但尚未 `start` 的任务）进入 `unstarted_tasks` 单独列出；首次排队仍严格按首次 `WAITING` → 首次 `ALLOCATED` 计算，因此已分配未 start 的任务也会有首次排队值。

## 页面

`web/static/` 由 `go:embed` 直接挂到 `cmd/api`，无 npm、无打包器：

- 创建草稿、选择/上传代码文件、配置 JSON、提交分析、取消。
- GPU 0–3 占用卡与等待队列；退避中/等待中/运行中提示，等待原因和队号。
- SSE 实时更新；`event_id` 去重；游标重置重新拉快照；断线 5 秒快照轮询兜底。
- 模拟执行端面板：start/heartbeat/progress/exit、重复上报、旧 attempt/错误 runner、自动心跳、STALE 恢复、运行中取消后延迟退出、进程组存活告警。
- 指标页与逐 attempt 历史/最近事件展开。

浏览器端到端验收使用 headless Chrome，真实上传文件、提交、运行、取消和退出，控制台零 error、零 JS exception、无失败资源请求，favicon 为内联 data URI。

## 测试

```bash
go test -race ./... -count=1
# 53 个顶层测试全部通过
```

Go 集成测试使用真实 MySQL 8.0 与 RabbitMQ 4-management 容器；Go 1.22.12 兼容性见测试报告（本机 macOS 直接构建部分含 `net/http`/cgo 的 Go 1.22 二进制有 `dyld: missing LC_UUID` 平台问题，使用 Go 1.24.2 正常，`-tags netgo` 下 Go 1.22 全量测试通过）。

## Git 历史与旧 Python 基线

当前工作树已整理为纯 Go 服务端加原生 JS 前端；唯一的 Python 文件是只读 AST 子进程 `internal/analysis/python_ast.py`，它不是旧 FastAPI 服务。旧 FastAPI/SQLite 版本已归档在 Git tag **`v0.4-python`**（提交 `25a9fde`，清理前其回归为 16 passed）和远端历史中，可按需单独取出；当前工作树不再包含旧服务、旧 Python 测试或旧 Python 虚拟环境。

## 本轮边界

- 单节点四卡；没有节点注册 API、跨节点调度、节点失联接管、真实节点 Agent 或真实 GPU 进程组核查。`process_group_exited` 由执行端自报，服务端只能按上报快照执行。
- 单实例运行配置；没有多实例 leader、鉴权、TLS 或高可用协议。同一资源池的分卡仍由 `nodes` 行锁串行化。
- SSE 是 MySQL 提交事件上的短轮询推送，不是跨实例 pub/sub；重连补读按 `event_id`，断线 5 秒快照轮询为前端兜底。
- 健康/超时阈值可调，但不会自动杀进程；STALE/STALLED 只告警。
- 显存估算为 AST/配置/AI 辅助字段的历史与启发式估算，不执行真实训练、不声称显存误差或吞吐指标。
