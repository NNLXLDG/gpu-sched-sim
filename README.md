# GPU Task Scheduler

一个本地可运行的 **GPU 任务调度仿真平台 + 控制面**：后端是 FastAPI + SQLite，前端是原生 JavaScript + SVG，不连接真实 CUDA/GPU Worker。项目聚焦三件事：

1. 在 3 台 × 4 卡节点上比较 FIFO、贪心回填、队首预留 + 回填；
2. 用 Web 时间轴回放任务排队、启动、占用和结束过程；
3. 用 SQLite 控制面验证多卡原子分配、心跳超时隔离、旧实例停止后重排队和过期回调拒绝。

## 快速开始

需要 Python 3.11–3.13 和 [uv](https://docs.astral.sh/uv/)。

```bash
# 在仓库根目录执行
uv sync
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000
```

打开 <http://127.0.0.1:8000>。首次启动会自动创建 `data/scheduler.db`，并初始化 3 个 READY 节点、每节点 4 张 GPU。

测试：

```bash
uv run pytest -q
```

## 页面

### 调度仿真

- 调整节点数、每节点 GPU 数；
- 添加/编辑任务的到达时间、GPU 数、运行时间、类型；
- 一键载入内置的五任务预留/回填示例；
- 任选 FIFO / 贪心回填 / 队首预留回填运行；
- 查看每个任务的 P50、P95、4-GPU P95、1-GPU P95、makespan、GPU 利用率；
- 按节点和 GPU 卡号绘制 SVG 时间轴，点击任务块查看到达、排队、运行区间、节点和卡号。

### 2,000 任务基准

- 3 台节点，每节点 4 张 GPU；
- 可调整任务数、随机种子和平均到达间隔；
- 默认工作负载：15% 的 4-GPU 训练任务（运行 45–75 分钟）和 85% 的 1-GPU 评测任务（运行 5–15 分钟），到达间隔服从均值为 5.8 分钟的泊松过程；
- 可复现实验，默认 `seed=2026`。

### 控制面与故障

- 查看节点状态、generation、当前 instance、心跳时间、GPU 使用情况；
- 发送心跳、模拟心跳超时、隔离节点、确认旧实例停止、重启节点；
- 创建控制面任务并立即申请 GPU；
- 查看 GPU 租约、任务状态、执行版本和事件日志；
- “旧回调”按钮用于验证过期的完成回调会被服务端拒绝。

## 调度算法

统一约束：

- 任务不抢占；
- 多卡任务必须在同一节点上一次性获得全部 GPU；
- 节点默认同构，GPU 数量可配置；
- 所有策略都从仿真时间 0 开始，按到达和完成事件推进。

### FIFO

严格按到达顺序处理。队首任务当前拿不到所需 GPU 时，后续任务不得越过它启动。这是队首阻塞的基线。

### 贪心回填

每次事件时扫描等待队列，能立即装入空闲 GPU 的后续任务就启动。它可以让小任务提前运行，但也可能占用空闲卡，推迟队首 4-GPU 任务。

### 队首预留 + 回填

队首任务当前无法启动时，先在某个节点上找到它最早可启动的连续 `gpu_count × duration` 时间窗，并把该窗口预留下来。然后按到达顺序尝试后续任务：

- 只有在不占用预留窗口、且不推迟队首预定启动时间时，才允许立即回填；
- 到预留启动时间后，队首任务按原定时间启动；
- 下一个队首任务继续执行同样的预留逻辑。

## 五任务验真

固定场景：

- 1 台节点 × 4 张 GPU；
- A、B：第 0 分钟到达，各 1 卡，运行 20 分钟；
- C：第 1 分钟到达，4 卡，运行 15 分钟；
- D、E：第 2 分钟到达，各 1 卡，运行 1 分钟。

实测结果：

| 策略 | C 启动 | D 启动 | E 启动 |
| --- | ---: | ---: | ---: |
| FIFO | 20 | 35 | 35 |
| 贪心回填 | 20 | 2 | 2 |
| 队首预留 + 回填 | 20 | 2 | 2 |

FIFO 下 D、E 各等待 33 分钟；预留回填下它们立即运行，而四卡训练仍在第 20 分钟启动。该场景已固化在 `tests/test_scheduler.py` 和 `/api/scenarios/five-task`。

## 2,000 任务实测结果

默认配置：3 台四卡节点，2,000 个任务，`seed=2026`，均值 5.8 分钟的泊松到达，15% 4-GPU 训练（45–75 分钟），85% 1-GPU 评测（5–15 分钟）。

| 策略 | 整体 P95（分钟） | 4-GPU P95（分钟） | 1-GPU P95（分钟） | 利用率 |
| --- | ---: | ---: | ---: | ---: |
| FIFO | 48.50 | 48.73 | 48.34 | 0.6397 |
| 贪心回填 | 36.22 | 55.83 | 32.18 | 0.6397 |
| 队首预留 + 回填 | 40.88 | 46.87 | 39.42 | 0.6397 |

- 相对 FIFO，预留回填把整体 P95 等排队时间从 48.50 分钟降到 40.88 分钟，约降低 **15.7%**；
- 相对贪心回填，预留回填把 4-GPU 任务 P95 从 55.83 分钟降到 46.87 分钟，约降低 **16.0%**；
- 贪心回填的整体 P95 更低，是因为它更激进地让单卡评测插队；代价是大任务尾部等待更长。

这些数字由 `POST /api/benchmark` 现场计算，也由 `tests/test_scheduler.py` 锁定。若调整负载参数、种子或任务混合比例，结果会变化，应以实际输出为准。

## SQLite 控制面

数据库路径默认 `data/scheduler.db`，通过 `GPU_SCHEDULER_DB` 可覆盖。数据库开启 WAL、`busy_timeout=10000` 和 `foreign_keys=ON`。

### 表

| 表 | 用途 |
| --- | --- |
| `nodes` | 节点状态、GPU 数、当前 instance、generation、最近心跳 |
| `tasks` | 任务配置、状态、节点、当前 instance、execution_version |
| `gpu_leases` | 当前活跃 GPU 租约；`(node_id, gpu_index)` 在 `active=1` 下唯一 |
| `task_events` | 任务/节点生命周期事件日志 |

### 多卡原子分配

`allocate_task` 在一个 `BEGIN IMMEDIATE` 事务中完成：

1. 读取任务状态并检查 READY 节点；
2. 检查同一节点上所需卡是否全部空闲；
3. 更新任务为 RUNNING，并把所有 GPU 写入 `gpu_leases`；
4. 任一步失败则回滚，任务保持等待状态，不会出现部分占卡。

`tests/test_control.py` 使用 12 个线程同时申请最后一张卡，实测只有 1 个成功，其余 11 个进入等待。多卡任务的回滚路径也有单独测试。

### 心跳与故障恢复

1. 节点定期发送心跳，必须带当前 `instance_id + generation`；
2. 超过 `HEARTBEAT_TIMEOUT_SECONDS`（默认 30 秒）没有心跳，后台巡检把节点置为 `QUARANTINED`；
3. 隔离阶段**不释放租约、不改任务状态**，防止旧实例未停止就被提前复用；
4. 收到匹配当前实例的 `stop-ack` 后，节点变为 `OFFLINE`，该节点租约置为 inactive，运行中的任务进入 `REQUEUED`；
5. 重启节点会增加 generation 并生成新 instance，只有新实例能重新接单；
6. 旧实例心跳或完成回调因 instance/version 不匹配被拒绝，避免旧实例覆盖新结果或释放已经重新分配的 GPU。

测试覆盖了“心跳超时后仍保留 RUNNING + 租约 → stop-ack 后才重排队 → 重启 → 旧回调 409 → 新版本完成”的完整链路。

## API

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | `/api/health` | 服务状态与心跳配置 |
| GET | `/api/scenarios/five-task` | 五任务固定场景 |
| POST | `/api/simulate` | 自定义节点/任务/策略的调度仿真 |
| POST | `/api/benchmark` | 生成并运行可复现的合成任务基准 |
| GET | `/api/control/state` | 节点、任务、租约和最近事件 |
| POST | `/api/control/reset` | 重置节点并清空控制面数据 |
| POST | `/api/control/nodes/{id}/heartbeat` | 心跳（instance + generation） |
| POST | `/api/control/nodes/{id}/fail` | 模拟节点失联 |
| POST | `/api/control/nodes/{id}/stop-ack` | 旧实例停止确认 |
| POST | `/api/control/nodes/{id}/restart` | 新 generation 重启节点 |
| POST | `/api/control/check-timeouts` | 手动触发一次心跳超时巡检 |
| POST | `/api/control/tasks` | 创建控制面任务，可选择立即分配 |
| POST | `/api/control/tasks/{id}/allocate` | 为任务申请多卡租约 |
| POST | `/api/control/tasks/{id}/complete` | 带 instance/version 的任务完成回调 |
| POST | `/api/control/dispatch` | 按顺序调度等待中的任务 |
| GET | `/api/control/events` | 生命周期事件 |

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
├── tests/
├── data/                 # 首次运行创建的 SQLite 数据
└── pyproject.toml
```

## 范围与限制

- 这是**仿真与控制面原型**，不执行真实 CUDA kernel，也不读取真实 nvidia-smi；请按原型项目定位使用。
- SQLite 是本机单文件数据库，适合单机和教学/原型演示；多机生产调度需要换 PostgreSQL/MySQL 并引入真正的 Worker 协议。
- 调度时间是连续时间事件仿真；用“到达、完成、预留启动”三类事件推进，不是逐分钟硬推。
- 任务完成回调只做版本与实例一致性校验，不包含结果内容校验。
