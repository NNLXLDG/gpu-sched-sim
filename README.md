# GPU Task Scheduler

![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat-square&logo=fastapi&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat-square&logo=sqlite&logoColor=white)
![tests 16 passed](https://img.shields.io/badge/tests-16%20passed-brightgreen?style=flat-square)

一个本地可运行的 **GPU 任务调度仿真平台 + 控制面**：FastAPI + SQLite 后端、原生 JavaScript + SVG 前端，不连接真实 CUDA/GPU Worker。

**职责边界**：FIFO、贪心回填、队首预留 + 回填只在内存仿真引擎中运行；SQLite 控制面的 `dispatch` 按等待队列顺序分配，不复用这三种策略。

技术方案与实现细节：[docs/技术实现方案.md](docs/技术实现方案.md)

<p align="center">
  <a href="docs/screenshots/reservation-timeline.png"><img src="docs/screenshots/reservation-timeline.png" alt="五任务场景：曾作为队首预留的任务以虚线框标出" width="49%" /></a>
  <a href="docs/screenshots/benchmark-p95.png"><img src="docs/screenshots/benchmark-p95.png" alt="2,000 任务基准：各策略整体 P95 与 4-GPU P95 柱状图" width="49%" /></a>
</p>

> 左：五任务时间轴，虚线框为曾作为队首预留的任务；右：2,000 任务基准 P95 对比。

## 调度算法与实验结果

三种策略共享以下约束：任务不抢占；多卡任务必须在同一节点一次性获得全部 GPU；节点默认同构、GPU 数量可配置；仿真从时间 0 开始，由到达、完成、预留启动三类事件推进。

| 策略 | 行为 | 取舍 |
| --- | --- | --- |
| FIFO | 严格按到达顺序处理；队首拿不到所需 GPU 时，后续任务不得越过 | 队首阻塞基线 |
| 贪心回填 | 每次事件扫描等待队列，能立即装入空闲 GPU 的后续任务就启动 | 小任务提前运行，但可能推迟队首 4-GPU 任务 |
| 队首预留 + 回填 | 为无法立即启动的队首，在某一节点上预留最早可启动的连续 `gpu_count × duration` 窗口；仅在不占用该窗口且不推迟队首启动时回填 | 保护当前队首；不做未来到达预测或全局优化 |

### 五任务场景

固定输入：1 节点 × 4 GPU。A、B 在 0 分钟到达（各 1 卡、20 分钟）；C 在 1 分钟到达（4 卡、15 分钟）；D、E 在 2 分钟到达（各 1 卡、1 分钟）。

启动时间，单位分钟：

| 策略 | C | D | E |
| --- | ---: | ---: | ---: |
| FIFO | 20 | 35 | 35 |
| 贪心回填 | 20 | 2 | 2 |
| 队首预留 + 回填 | 20 | 2 | 2 |

FIFO 下 D、E 各等待 33 分钟；队首预留 + 回填下它们在第 2 分钟启动，C 仍在第 20 分钟启动。该场景固化在 [tests/test_scheduler.py](tests/test_scheduler.py) 和 `/api/scenarios/five-task`。

### 2,000 任务实测结果

默认配置：3 台四卡节点、2,000 个任务、`seed=2026`；到达间隔服从均值 5.8 分钟的泊松过程；15% 为 4-GPU 训练（45–75 分钟），85% 为 1-GPU 评测（5–15 分钟）。

| 策略 | 整体 P95（分钟） | 4-GPU P95（分钟） | 1-GPU P95（分钟） | 利用率 |
| --- | ---: | ---: | ---: | ---: |
| FIFO | 48.50 | 48.73 | 48.34 | 0.6397 |
| 贪心回填 | 36.22 | 55.83 | 32.18 | 0.6397 |
| 队首预留 + 回填 | 40.88 | 46.87 | 39.42 | 0.6397 |

- 相对 FIFO，预留回填把整体 P95 排队时间从 48.50 分钟降到 40.88 分钟，约降低 **15.7%**；
- 相对贪心回填，预留回填把 4-GPU 任务 P95 从 55.83 分钟降到 46.87 分钟，约降低 **16.0%**；
- 贪心回填的整体 P95 更低，是因为它更激进地让单卡评测插队；代价是 4-GPU 任务尾部等待更长。

这些数字由 `POST /api/benchmark` 现场计算，并由 [tests/test_scheduler.py](tests/test_scheduler.py) 断言；调整负载、种子或任务混合比例后会变化。

基准响应同时返回每个策略和总计 `elapsed_ms`：`time.perf_counter()` 现场测量，仅统计仿真回放，不含任务生成，数值依赖运行环境。

## 控制面设计要点

SQLite 只用于控制面，默认路径 `data/scheduler.db`，可用 `GPU_SCHEDULER_DB` 覆盖；启用 WAL、`busy_timeout=10000` 和 `foreign_keys=ON`。DDL 未声明 `FOREIGN KEY` 约束，跨表引用由应用代码维护。完整事务边界、HTTP 状态语义与故障链路见 [技术实现方案](docs/技术实现方案.md)。

### 表结构

| 表 | 用途 |
| --- | --- |
| `nodes` | 节点状态、GPU 数、当前 instance、generation、最近心跳 |
| `tasks` | 任务配置、状态、节点、当前 instance、execution_version |
| `gpu_leases` | 当前活跃 GPU 租约；`(node_id, gpu_index)` 在 `active=1` 下唯一 |
| `task_events` | 任务/节点生命周期事件日志 |

### 机制与源码入口

| 机制 | 实现要点 | 源码入口 |
| --- | --- | --- |
| 多卡原子分配 | `BEGIN IMMEDIATE` 内检查容量、更新任务并写入全部 GPU 租约；任一步失败整体回滚；局部唯一索引兜底 | `ControlDB.allocate_task` · [control.py](app/control.py) |
| 事务化状态流转 | `heartbeat`、`quarantine_stale_nodes`、`fail_node`、`stop_ack`、`restart_node` 在事务内读取和校验，以旧状态/实例/generation 为条件执行 UPDATE 并检查 `rowcount` | `ControlDB` · [control.py](app/control.py) |
| 节点实例围栏 | `generation + instance_id` 拒绝旧心跳和停止确认；隔离不释放租约；stop-ack 后任务进入 `REQUEUED`、节点 `OFFLINE`，需 `dispatch`/`allocate` 才重新分配 | `heartbeat` · `stop_ack` · `restart_node` · [control.py](app/control.py) |
| 任务版本围栏 | `execution_version` 随每次分配递增；`complete_task` 校验任务状态、请求实例/版本及节点当前实例，并在 `BEGIN IMMEDIATE` 内按 `task_id + execution_version + active=1` 释放租约 | `ControlDB.complete_task` · [control.py](app/control.py) |
| 控制面调度边界 | `dispatch` 按 `(arrival_time, created_at, task_id)` 取 `QUEUED/REQUEUED` 任务，逐个调用 `allocate_task`，遇到第一个 `CapacityError` 停止；不等待未来 `arrival_time`，不维护预留窗口 | `ControlDB.dispatch_queued` · [control.py](app/control.py) |

## 测试与验证

```bash
uv run pytest -q
# 16 passed
```

| 验证项 | 方法 | 结果 |
| --- | --- | --- |
| 自动化测试 | 调度器 6 + 控制面 8 + API 2 | **16 passed** |
| 并发抢卡与回滚注入 | `threading.Barrier(12)` 对齐 12 个线程争抢最后一张 GPU；SQLite 触发器令第二个 GPU 租约插入失败 | 1 个成功、11 个进入等待；任务与首个租约完整回滚，任务回到 `QUEUED`、`execution_version=0` |
| 心跳/巡检竞态回归 | 心跳与超时巡检从同一屏障并发执行，重复 30 轮 | 不会出现“心跳已接受但节点被隔离” |
| 实验结果断言 | 五任务启动时间；默认 2,000 任务整体 P95 / 4-GPU P95 | 与本页数字一致（如 FIFO 48.50、预留回填 40.88） |

## 快速开始

需要 Python 3.11–3.13 和 [uv](https://docs.astral.sh/uv/)。

```bash
uv sync
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000
```

- 页面：<http://127.0.0.1:8000>
- 交互式 API 文档：<http://127.0.0.1:8000/docs>

首次启动会自动创建 `data/scheduler.db`，并初始化 3 个 READY 节点、每节点 4 张 GPU。

页面分为调度仿真、2,000 任务基准、控制面与故障三个视图，覆盖任务配置、时间轴回放、策略对比和故障演练。

## 目录

```text
gpu-task-scheduler/
├── app/
│   ├── api.py            # FastAPI 路由
│   ├── control.py        # SQLite 控制面：租约、心跳、故障
│   ├── main.py           # 应用工厂、后台心跳巡检、异常映射
│   ├── scheduler.py      # 事件驱动调度器与指标
│   ├── schemas.py        # API 请求模型
│   ├── simulation.py     # 五任务场景与 2,000 任务生成器
│   └── static/           # 原生 JavaScript + SVG 页面
├── docs/
│   ├── screenshots/      # README 截图
│   └── 技术实现方案.md
├── tests/
├── data/                 # 首次运行创建的 SQLite 数据
└── pyproject.toml
```

## 范围与限制

- **仿真与控制面原型**：不执行真实 CUDA kernel，也不读取 `nvidia-smi`；GPU 资源以 `gpu_count` 建模。
- SQLite 是单机单文件数据库；WAL 与 `busy_timeout` 覆盖本机并发，多机生产调度需要替换数据库并引入真实 Worker 协议。
- 调度时间是连续时间事件仿真，由到达、完成、预留启动三类事件推进，不是逐分钟步进。
- 完成回调只校验实例、版本与任务状态，不校验结果内容或真实执行证据。
