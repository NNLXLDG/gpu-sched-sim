const $ = (selector) => document.querySelector(selector);
const $$ = (selector) => Array.from(document.querySelectorAll(selector));

const STATUS_LABELS = {
  CREATED: "草稿",
  SUBMITTED: "已提交",
  ANALYZING: "分析中",
  WAITING: "等待中",
  ALLOCATED: "已分配",
  RUNNING: "运行中",
  RETRY_WAIT: "退避中",
  STOPPING: "停止中",
  SUCCEEDED: "成功",
  FAILED: "失败",
  CANCELLED: "已取消",
};

const EVENT_LABELS = {
  TASK_CREATED: "创建任务",
  TASK_SUBMITTED: "提交任务",
  TASK_ANALYSIS_STARTED: "开始分析",
  TASK_QUEUED: "进入等待队列",
  TASK_ALLOCATED: "分配 GPU",
  TASK_STARTED: "执行端认领",
  TASK_STOP_REQUESTED: "请求停止",
  TASK_CANCELLED: "任务取消",
  TASK_RETRY_SCHEDULED: "安排退避",
  TASK_RETRY_ENQUEUED: "到期重新排队",
  TASK_SUCCEEDED: "执行成功",
  TASK_FAILED: "最终失败",
  TASK_WAITING_UPDATED: "等待状态更新",
  TASK_HEALTH_CHANGED: "健康状态变化",
  TASK_PROGRESS_UPDATED: "进度更新",
  TASK_PROCESS_GROUP_ALIVE: "进程组仍在运行",
  TASK_ALLOCATION_EXPIRED: "未认领超时撤销",
};

const ACTIVE_STATUSES = new Set(["ALLOCATED", "RUNNING", "STOPPING"]);
const CANCELLABLE_STATUSES = new Set([
  "CREATED", "SUBMITTED", "ANALYZING", "WAITING", "ALLOCATED", "RUNNING", "RETRY_WAIT",
]);
const ALERT_EVENTS = new Set([
  "TASK_RETRY_SCHEDULED", "TASK_FAILED", "TASK_CANCELLED", "TASK_STOP_REQUESTED",
  "TASK_HEALTH_CHANGED", "TASK_PROCESS_GROUP_ALIVE", "TASK_ALLOCATION_EXPIRED",
]);
const GOOD_EVENTS = new Set([
  "TASK_STARTED", "TASK_SUCCEEDED", "TASK_ALLOCATED", "TASK_RETRY_ENQUEUED",
]);

const DEFAULT_CODE = [
  "from torch.nn.parallel import DistributedDataParallel",
  "",
  "def build(model):",
  "    return DistributedDataParallel(model)",
  "",
].join("\n");

const DEFAULT_CONFIG = JSON.stringify({
  model: "demo-model",
  parameters: 125000000,
  layers: 12,
  hidden_size: 768,
  sequence_length: 512,
  micro_batch_size: 4,
  global_batch_size: 32,
  precision: "bf16",
  optimizer: "adamw",
  parallelism: "ddp",
  supports_multi_gpu: true,
}, null, 2);

const state = {
  tasks: [],
  nodes: [],
  cursor: 0,
  thresholds: {
    heartbeat_interval_seconds: 2,
    stale_after_seconds: 12,
    stalled_after_seconds: 900,
    unclaimed_timeout_seconds: 60,
  },
  nodeId: "—",
  activeTab: "tasks",
  expandedTaskId: null,
  details: new Map(),
  reportTaskId: null,
  reportRenderKey: null,
  runnerDrafts: new Map(),
  lastReports: new Map(),
  reportOutcome: null,
  liveEvents: [],
  seenEvents: new Set(),
  eventSource: null,
  sseConnected: false,
  fallbackTimer: null,
  refreshTimer: null,
  stateSerial: 0,
  lastUpdated: null,
  draftTaskId: null,
  submitKeys: new Map(),
  metrics: null,
  autoHeartbeatTaskId: null,
  autoHeartbeatTimer: null,
  reportQueue: Promise.resolve(),
  toastTimer: null,
};

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (character) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[character]));
}

function numberOf(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function formatSeconds(seconds, digits = 1) {
  const value = Math.max(0, numberOf(seconds));
  if (value >= 120) return `${(value / 60).toFixed(digits)} 分`;
  return `${value.toFixed(digits)} 秒`;
}

function formatDateTime(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return escapeHtml(String(value));
  return date.toLocaleTimeString("zh-CN", { hour12: false });
}

function formatDateTimeLong(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return escapeHtml(String(value));
  return `${date.toLocaleDateString("zh-CN")} ${date.toLocaleTimeString("zh-CN", { hour12: false })}`;
}

function secondsUntil(value) {
  if (!value) return 0;
  return Math.max(0, (new Date(value).getTime() - Date.now()) / 1000);
}

function api(path, options = {}) {
  const headers = { Accept: "application/json", ...(options.headers || {}) };
  if (options.body !== undefined && !headers["Content-Type"]) {
    headers["Content-Type"] = "application/json";
  }
  return fetch(path, { ...options, headers }).then(async (response) => {
    const text = await response.text();
    let payload = null;
    if (text) {
      try { payload = JSON.parse(text); } catch (_) { payload = text; }
    }
    if (!response.ok) {
      const message = payload && payload.error ? payload.error : `HTTP ${response.status}`;
      const error = new Error(message);
      error.status = response.status;
      throw error;
    }
    return payload;
  });
}

function toast(message, isError = false) {
  const element = $("#toast");
  element.textContent = message;
  element.className = `toast show${isError ? " error" : ""}`;
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => element.classList.remove("show"), 4200);
}

function taskById(taskId) {
  return state.tasks.find((task) => Number(task.task_id) === Number(taskId)) || null;
}

function taskName(task) {
  return task && task.name ? task.name : `任务 #${task ? task.task_id : "?"}`;
}

function stateLabel(status) {
  return STATUS_LABELS[status] || status || "未知";
}

function eventLabel(type) {
  return EVENT_LABELS[type] || type;
}

function eventClass(type) {
  if (GOOD_EVENTS.has(type)) return "good";
  if (type === "TASK_FAILED" || type === "TASK_CANCELLED" || type === "TASK_ALLOCATION_EXPIRED") return "error";
  if (ALERT_EVENTS.has(type)) return "alert";
  return "";
}

function currentAttempt(task) {
  if (!task || !Array.isArray(task.attempts)) return null;
  return task.attempts.find((attempt) => attempt.attempt === task.attempt) || null;
}

function devicesText(devices) {
  if (!Array.isArray(devices) || devices.length === 0) return "—";
  return devices.map((device) => `GPU ${device.device_id}`).join("、");
}

function generalFreeCount() {
  for (const node of state.nodes) {
    const devices = (node.devices || []).filter((device) => device.device_id > 0);
    if (devices.length > 0) {
      return devices.filter((device) => !device.task_id).length;
    }
  }
  return 0;
}

function healthText(health) {
  if (health === "STALE") return "心跳中断，正在核查";
  if (health === "STALLED") return "长时间无新步数，可能卡死";
  if (health === "OK") return "心跳正常";
  return "等待联系";
}

function healthBadge(attempt) {
  if (!attempt || !attempt.health || attempt.health === "UNKNOWN") return "";
  const className = attempt.health === "STALE" ? "health-STALE" : attempt.health === "STALLED" ? "health-STALLED" : "health-OK";
  return `<span class="health-badge ${className}">${escapeHtml(healthText(attempt.health))}</span>`;
}

function progressInfo(attempt) {
  if (!attempt) return { text: "进度未知（脚本未报步数）", percent: null };
  if (attempt.total_steps !== null && attempt.total_steps !== undefined) {
    const total = Number(attempt.total_steps);
    const step = Number(attempt.progress_step || 0);
    const percent = total > 0 ? Math.min(100, Math.max(0, (step / total) * 100)) : 0;
    return { text: `${step} / ${total}（${percent.toFixed(1)}%）`, percent };
  }
  if (attempt.progress_at || Number(attempt.progress_step || 0) > 0) {
    return { text: `已报告 ${attempt.progress_step} 步（进度未知）`, percent: null };
  }
  return { text: "进度未知（脚本未报步数）", percent: null };
}

function taskPrompt(task) {
  if (!task) return "—";
  const attempts = Array.isArray(task.attempts) ? task.attempts : [];
  const current = currentAttempt(task);
  if (task.status === "RETRY_WAIT") {
    const last = attempts.slice().sort((left, right) => right.attempt - left.attempt)[0];
    const released = last && Array.isArray(last.devices) && last.devices.length > 0
      ? `，已释放 ${devicesText(last.devices)}` : "";
    const remaining = task.retry_at ? secondsUntil(task.retry_at) : 0;
    const count = last ? last.attempt : task.attempt;
    return `第 ${count} 次执行失败${released}。${formatSeconds(remaining)} 后重新排队。`;
  }
  if (task.status === "WAITING") {
    const detail = task.wait_detail || {};
    const queue = task.queue_no !== null && task.queue_no !== undefined ? `队号 ${task.queue_no}` : "排队中";
    if (task.wait_reason === "INCOMPATIBLE_POOL") {
      return `等待匹配资源池：当前四卡节点不满足该任务的显存或卡型要求。${queue}。`;
    }
    const required = detail.min_general_gpus;
    const available = generalFreeCount();
    const need = required ? `需要 ${required} 张通用卡，当前可用 ${available} 张。` : "";
    const prefix = task.attempt > 0 ? "已重新排队" : "等待中";
    return `${prefix}，${queue}。${need}已执行 ${task.attempt}/3 次。`;
  }
  if (task.status === "RUNNING" && current) {
    return `第 ${current.attempt}/3 次执行中，正在使用 ${devicesText(current.devices)}。可展开查看上一次失败原因。` +
      (current.health === "STALE" ? " 心跳中断，正在核查。" : current.health === "STALLED" ? " 长时间无新步数，正在核查。" : "");
  }
  if (task.status === "STOPPING" && current) {
    return `第 ${current.attempt}/3 次执行正在停止，等待整个进程组退出；${devicesText(current.devices)} 仍保留。` +
      (current.health === "STALE" ? " 心跳中断，正在核查。" : "");
  }
  if (task.status === "ALLOCATED" && current) {
    const elapsed = Math.max(0, (Date.now() - new Date(current.allocated_at).getTime()) / 1000);
    const timeout = numberOf(state.thresholds.unclaimed_timeout_seconds, 60);
    return `已分配 ${devicesText(current.devices)}，等待执行端认领。已分配约 ${formatSeconds(elapsed)}，超过 ${timeout.toFixed(0)} 秒将自动撤销。`;
  }
  if (task.status === "SUCCEEDED") return `执行成功，已释放 GPU。共执行 ${task.attempt}/3 次。`;
  if (task.status === "FAILED") return `第 ${task.attempt}/3 次执行失败，达到执行次数上限。`;
  if (task.status === "CANCELLED") return "任务已取消，当前不占用 GPU。";
  if (task.status === "ANALYZING") return "分析器正在解析代码和配置，完成后自动进入等待队列。";
  if (task.status === "SUBMITTED") return "任务已提交，等待分析消息处理。";
  if (task.status === "CREATED") return "草稿尚未提交；请上传代码、保存草稿并提交。";
  return "—";
}

function setConnection(kind, text) {
  const dot = $("#connectionDot");
  dot.className = `pulse${kind === "offline" ? " offline" : kind === "pending" ? " pending" : ""}`;
  $("#connectionText").textContent = text;
}

/* ---------- tabs and state ---------- */
function switchTab(name) {
  state.activeTab = name;
  $$(".tab").forEach((button) => button.classList.toggle("active", button.dataset.tab === name));
  $$(".tab-panel").forEach((panel) => panel.classList.toggle("active", panel.id === `tab-${name}`));
  if (name === "metrics") loadMetrics(true).catch((error) => toast(error.message, true));
  if (name === "report") {
    ensureReportSelection();
    renderReportPanel();
  }
}

function ensureReportSelection() {
  if (state.tasks.some((task) => task.task_id === state.reportTaskId)) return;
  const active = state.tasks.find((task) => ["RUNNING", "STOPPING", "ALLOCATED", "RETRY_WAIT", "WAITING"].includes(task.status));
  state.reportTaskId = active ? active.task_id : (state.tasks[0] ? state.tasks[0].task_id : null);
  state.reportRenderKey = null;
}

function renderHeader() {
  if (state.nodes.length > 0) state.nodeId = state.nodes[0].node_id;
  $("#nodeId").textContent = state.nodeId || "—";
  $("#eventCursor").textContent = String(state.cursor);
  $("#lastUpdated").textContent = state.lastUpdated ? formatDateTime(state.lastUpdated) : "—";
  $("#heartbeatHint").textContent = numberOf(state.thresholds.heartbeat_interval_seconds, 2).toString();
  $("#staleHint").textContent = numberOf(state.thresholds.stale_after_seconds, 12).toString();
}

function renderNodes() {
  const container = $("#nodeGrid");
  if (!state.nodes.length) {
    container.innerHTML = '<div class="empty-state">默认四卡节点还未出现。请确认 cmd/api 已启动并完成迁移。</div>';
    $("#nodeStatus").textContent = "—";
    return;
  }
  let total = 0;
  let busy = 0;
  const parts = [];
  for (const node of state.nodes) {
    const devices = (node.devices || []).slice().sort((left, right) => left.device_id - right.device_id);
    for (const device of devices) {
      total += 1;
      if (device.task_id) busy += 1;
      const poolLabel = device.pool_label === "dedicated" ? "单卡专用位" : "通用池";
      const owner = device.task_id
        ? `${device.task_name || `任务 #${device.task_id}`} · attempt ${device.attempt ?? "?"}`
        : "空闲";
      const model = `${escapeHtml(device.gpu_model || "GPU")} · ${(numberOf(device.memory_mb) / 1024).toFixed(0)} GiB`;
      parts.push(`<article class="device-card ${device.task_id ? "busy " : ""}${device.pool_label === "dedicated" ? "dedicated" : "general"}">
        <div class="device-head">
          <b>GPU ${device.device_id}</b>
          <span class="pool-tag ${device.pool_label === "dedicated" ? "dedicated" : "general"}">${poolLabel}</span>
        </div>
        <div class="${device.task_id ? "device-busy" : "device-free"}">${escapeHtml(owner)}</div>
        <div class="device-meta">${model}<br>设备 ${escapeHtml(device.status)} · 节点 ${escapeHtml(node.node_id)}（${escapeHtml(node.status)}）</div>
      </article>`);
    }
  }
  container.innerHTML = parts.join("");
  $("#nodeStatus").textContent = `${total} 卡 · ${busy} 占用 · ${total - busy} 空闲`;
}

function renderWaitingQueue() {
  const container = $("#waitingQueue");
  const waiting = state.tasks
    .filter((task) => task.status === "WAITING")
    .sort((left, right) => numberOf(left.queue_no, 1e12) - numberOf(right.queue_no, 1e12));
  const retry = state.tasks
    .filter((task) => task.status === "RETRY_WAIT")
    .sort((left, right) => new Date(left.retry_at || 0) - new Date(right.retry_at || 0));
  if (!waiting.length && !retry.length) {
    container.innerHTML = '<div class="empty-state">当前没有等待中的任务。</div>';
    return;
  }
  const items = [];
  for (const task of waiting) {
    items.push(`<div class="queue-item">
      <div class="queue-no">${task.queue_no !== null && task.queue_no !== undefined ? escapeHtml(task.queue_no) : "—"}</div>
      <div><div class="queue-title">#${escapeHtml(task.task_id)} · ${escapeHtml(taskName(task))}</div>
      <div class="queue-sub">${escapeHtml(taskPrompt(task))}</div></div>
    </div>`);
  }
  for (const task of retry) {
    items.push(`<div class="queue-item retry">
      <div class="queue-no">退避</div>
      <div><div class="queue-title">#${escapeHtml(task.task_id)} · ${escapeHtml(taskName(task))}</div>
      <div class="queue-sub">${escapeHtml(taskPrompt(task))}</div></div>
    </div>`);
  }
  container.innerHTML = items.join("");
}

function attemptDevices(task) {
  const attempt = currentAttempt(task);
  if (!attempt || !["ALLOCATED", "RUNNING", "STOPPING"].includes(task.status)) return "—";
  return devicesText(attempt.devices);
}

function renderTaskDetail(detail) {
  if (!detail) return '<div class="empty-state">加载执行历史…</div>';
  const attempts = Array.isArray(detail.attempts) ? detail.attempts.slice().sort((left, right) => left.attempt - right.attempt) : [];
  const attemptRows = attempts.length ? attempts.map((attempt) => {
    const progress = progressInfo(attempt);
    const exit = attempt.exit_code === null || attempt.exit_code === undefined ? "—" : String(attempt.exit_code);
    return `<tr>
      <td>#${attempt.attempt}<br><span class="muted">${escapeHtml(attempt.status)}</span></td>
      <td>${escapeHtml(devicesText(attempt.devices))}</td>
      <td>${escapeHtml(formatDateTimeLong(attempt.started_at || attempt.allocated_at))}<br><span class="muted">至 ${escapeHtml(formatDateTime(attempt.released_at))}</span></td>
      <td>${escapeHtml(progress.text)}</td>
      <td>${attempt.gpu_seconds === null || attempt.gpu_seconds === undefined ? "—" : Number(attempt.gpu_seconds).toFixed(2)} s</td>
      <td>${escapeHtml(healthText(attempt.health))}<br><span class="muted">seq ${escapeHtml(attempt.last_seq)}</span></td>
      <td>${escapeHtml(exit)}<br><span class="muted">${escapeHtml(attempt.termination_reason || "—")}</span>${attempt.oom_peak_memory_mb ? `<br><span class="muted">OOM ${escapeHtml(attempt.oom_peak_memory_mb)} MB</span>` : ""}</td>
    </tr>`;
  }).join("") : '<tr><td colspan="7" class="empty-state">尚未进入执行。</td></tr>';
  const events = Array.isArray(detail.events) ? detail.events.slice().reverse() : [];
  const eventRows = events.length ? events.map((event) => `
    <div class="mini-event ${eventClass(event.type)}">
      <b>#${escapeHtml(event.event_id)} ${escapeHtml(eventLabel(event.type))}</b>
      <span class="muted"> · ${escapeHtml(formatDateTime(event.created_at))}</span>
      ${event.attempt ? `<br><span class="muted">attempt ${escapeHtml(event.attempt)}</span>` : ""}
      ${eventSummary(event) ? `<br>${escapeHtml(eventSummary(event))}` : ""}
    </div>`).join("") : '<div class="empty-state">暂无事件。</div>';
  return `<div class="detail-panel">
    <h3>任务 #${escapeHtml(detail.task_id)} · ${escapeHtml(taskName(detail))}</h3>
    <div class="muted">队列 ${escapeHtml(detail.queue_no ?? "—")} · attempt ${escapeHtml(detail.attempt)} · ${escapeHtml(stateLabel(detail.status))}</div>
    <div class="detail-grid" style="margin-top:12px">
      <div>
        <h3>历次执行诊断</h3>
        <div class="table-scroll"><table class="mini-table">
          <thead><tr><th>执行</th><th>卡</th><th>起止</th><th>进度</th><th>GPU·秒</th><th>健康/seq</th><th>退出</th></tr></thead>
          <tbody>${attemptRows}</tbody>
        </table></div>
      </div>
      <div>
        <h3>最近事件</h3>
        <div>${eventRows}</div>
      </div>
    </div>
  </div>`;
}

function renderTasks() {
  const body = $("#taskRows");
  const tasks = state.tasks.slice().sort((left, right) => {
    const priority = {
      ALLOCATED: 0, RUNNING: 1, STOPPING: 2, RETRY_WAIT: 3, WAITING: 4,
      ANALYZING: 5, SUBMITTED: 6, CREATED: 7, SUCCEEDED: 8, FAILED: 9, CANCELLED: 10,
    };
    const difference = (priority[left.status] ?? 20) - (priority[right.status] ?? 20);
    if (difference !== 0) return difference;
    return Number(right.task_id) - Number(left.task_id);
  });
  if (!tasks.length) {
    body.innerHTML = '<tr><td colspan="5" class="empty-state">还没有任务。到“提交任务”创建草稿、上传代码并提交分析。</td></tr>';
    return;
  }
  const rows = [];
  for (const task of tasks) {
    const attempt = currentAttempt(task);
    const progress = progressInfo(attempt);
    const expanded = state.expandedTaskId === task.task_id;
    const actions = [];
    actions.push(`<button data-action="details" data-task-id="${escapeHtml(task.task_id)}">${expanded ? "收起" : "详情"}</button>`);
    if (CANCELLABLE_STATUSES.has(task.status)) {
      actions.push(`<button data-action="cancel" data-task-id="${escapeHtml(task.task_id)}" class="danger">取消</button>`);
    }
    actions.push(`<button data-action="report" data-task-id="${escapeHtml(task.task_id)}">上报面板</button>`);
    const progressBar = progress.percent !== null
      ? `<progress max="100" value="${progress.percent}"></progress>` : "";
    rows.push(`<tr data-task-id="${escapeHtml(task.task_id)}">
      <td><div class="task-name">${escapeHtml(taskName(task))}</div><div class="task-id">#${escapeHtml(task.task_id)}</div></td>
      <td><span class="state-badge state-${escapeHtml(task.status)}">${escapeHtml(stateLabel(task.status))}</span></td>
      <td><div class="task-hint">${escapeHtml(taskPrompt(task))}</div></td>
      <td><div class="task-devices">${escapeHtml(attemptDevices(task))}</div>
        <div class="progress-text">${escapeHtml(progress.text)}${progressBar}</div>
        ${healthBadge(attempt)}
      </td>
      <td><div class="task-actions">${actions.join("")}</div></td>
    </tr>`);
    if (expanded) {
      rows.push(`<tr class="detail-row"><td colspan="5">${renderTaskDetail(state.details.get(task.task_id))}</td></tr>`);
    }
  }
  body.innerHTML = rows.join("");
}

function eventSummary(event) {
  if (!event) return "";
  if (event.payload && typeof event.payload === "object") {
    const payload = event.payload;
    if (payload.message) return payload.message;
    if (payload.to) return `${payload.from || "UNKNOWN"} → ${payload.to}${payload.reason ? ` (${payload.reason})` : ""}`;
    if (payload.devices) return `${payload.devices.map((device) => `GPU ${device.device_id}`).join("、")}`;
    if (payload.queue_no) return `队号 ${payload.queue_no}`;
    if (payload.retry_at) return `retry_at ${formatDateTime(payload.retry_at)}`;
    if (payload.progress_step !== undefined) return `步数 ${payload.progress_step}`;
    return "";
  }
  return "";
}

function renderLiveEvents() {
  const container = $("#liveEvents");
  if (!state.liveEvents.length) {
    container.innerHTML = '<div class="empty-state">暂未收到 SSE 事件。任务详情中可查看历史事件。</div>';
    return;
  }
  container.innerHTML = state.liveEvents.slice(0, 80).map((event) => `
    <div class="event-item ${eventClass(event.type)}">
      <b>#${escapeHtml(event.event_id)} ${escapeHtml(eventLabel(event.type))}</b>
      <span class="event-meta"> · ${escapeHtml(formatDateTime(event.created_at))}${event.task_id ? ` · 任务 #${escapeHtml(event.task_id)}` : ""}</span>
      ${eventSummary(event) ? `<br>${escapeHtml(eventSummary(event))}` : ""}
    </div>`).join("");
}

/* ---------- state and SSE ---------- */
async function loadState(options = {}) {
  const serial = ++state.stateSerial;
  try {
    const snapshot = await api("/api/state");
    if (serial !== state.stateSerial) return;
    state.tasks = Array.isArray(snapshot.tasks) ? snapshot.tasks : [];
    state.nodes = Array.isArray(snapshot.nodes) ? snapshot.nodes : [];
    state.thresholds = { ...state.thresholds, ...(snapshot.thresholds || {}) };
    state.cursor = options.resetCursor ? numberOf(snapshot.cursor) : Math.max(state.cursor, numberOf(snapshot.cursor));
    state.lastUpdated = new Date();
    ensureReportSelection();
    if (state.expandedTaskId && !taskById(state.expandedTaskId)) state.expandedTaskId = null;
    renderAll();
    if (options.resetCursor) {
      state.seenEvents.clear();
      state.liveEvents = [];
      renderLiveEvents();
    }
  } catch (error) {
    if (!options.silent) toast(`读取任务快照失败：${error.message}`, true);
    setConnection("offline", "API 暂不可用，等待重连");
    if (options.rethrow) throw error;
  }
}

async function loadTaskDetail(taskId) {
  try {
    const detail = await api(`/api/tasks/${encodeURIComponent(taskId)}`);
    state.details.set(detail.task_id, detail);
    if (state.expandedTaskId === detail.task_id) renderTasks();
  } catch (error) {
    if (state.expandedTaskId === taskId) {
      state.details.delete(taskId);
      renderTasks();
    }
    toast(`读取任务详情失败：${error.message}`, true);
  }
}

function scheduleStateRefresh(delay = 120) {
  clearTimeout(state.refreshTimer);
  state.refreshTimer = setTimeout(async () => {
    await loadState({ silent: true });
    if (state.expandedTaskId) loadTaskDetail(state.expandedTaskId);
    if (state.activeTab === "metrics") loadMetrics(true).catch(() => {});
  }, delay);
}

function trimSeenEvents() {
  if (state.seenEvents.size <= 2500) return;
  const keep = Array.from(state.seenEvents).slice(-1800);
  state.seenEvents = new Set(keep);
}

function handleEvent(event) {
  if (!event || !event.event_id) return;
  const id = Number(event.event_id);
  if (!Number.isFinite(id) || state.seenEvents.has(id)) return;
  state.seenEvents.add(id);
  trimSeenEvents();
  state.cursor = Math.max(state.cursor, id);
  state.liveEvents.unshift(event);
  if (state.liveEvents.length > 120) state.liveEvents.length = 120;
  renderHeader();
  renderLiveEvents();
  scheduleStateRefresh();
}

function stopFallbackPolling() {
  if (state.fallbackTimer) {
    clearInterval(state.fallbackTimer);
    state.fallbackTimer = null;
  }
}

function startFallbackPolling() {
  if (state.fallbackTimer) return;
  state.fallbackTimer = setInterval(async () => {
    if (state.sseConnected) return;
    await loadState({ silent: true });
    if (state.expandedTaskId) loadTaskDetail(state.expandedTaskId);
    if (state.activeTab === "metrics") loadMetrics(true).catch(() => {});
  }, 5000);
}

function closeEventSource() {
  if (state.eventSource) {
    state.eventSource.close();
    state.eventSource = null;
  }
}

function connectSSE(after) {
  closeEventSource();
  state.seenEvents.clear();
  const source = new EventSource(`/api/events?after=${encodeURIComponent(after)}`);
  state.eventSource = source;
  setConnection("pending", "正在连接事件流");
  source.onopen = () => {
    state.sseConnected = true;
    setConnection("online", "SSE 已连接 · MySQL 事件游标");
    stopFallbackPolling();
  };
  source.onmessage = (message) => {
    try {
      handleEvent(JSON.parse(message.data));
    } catch (_) {
      // A malformed hint is ignored; the next snapshot/event preserves facts.
    }
  };
  source.addEventListener("reset", async () => {
    closeEventSource();
    state.sseConnected = false;
    setConnection("pending", "游标已重置，重新读取快照");
    await loadState({ resetCursor: true, silent: false });
    connectSSE(state.cursor);
  });
  source.onerror = () => {
    state.sseConnected = false;
    setConnection("offline", "SSE 断开，5 秒快照轮询兜底");
    startFallbackPolling();
  };
}

/* ---------- report simulator ---------- */
function activeExecution(task) {
  return task && ["RUNNING", "STOPPING"].includes(task.status) && currentAttempt(task);
}

function nextSeq(attempt) {
  return (attempt && attempt.last_seq ? Number(attempt.last_seq) : 0) + 1;
}

function selectedReportTask() {
  return taskById(state.reportTaskId);
}

function ensureRunnerInput(task, force = false) {
  const input = $("#runnerId");
  const attempt = currentAttempt(task);
  if (!task) {
    input.value = "";
    input.disabled = true;
    return;
  }
  if (attempt && attempt.runner_id) {
    input.value = attempt.runner_id;
    input.disabled = true;
    state.runnerDrafts.set(task.task_id, attempt.runner_id);
    return;
  }
  if (task.status === "ALLOCATED" && attempt) {
    input.disabled = false;
    if (force || !input.value) {
      input.value = state.runnerDrafts.get(task.task_id) || `runner-${task.task_id}-${attempt.attempt}`;
    }
    state.runnerDrafts.set(task.task_id, input.value);
    return;
  }
  input.value = attempt && attempt.runner_id ? attempt.runner_id : "—";
  input.disabled = true;
}

function renderReportOptions() {
  const select = $("#reportTask");
  const current = state.reportTaskId;
  const options = state.tasks.slice().sort((left, right) => Number(left.task_id) - Number(right.task_id))
    .map((task) => `<option value="${escapeHtml(task.task_id)}"${task.task_id === current ? " selected" : ""}>#${escapeHtml(task.task_id)} · ${escapeHtml(taskName(task))} · ${escapeHtml(stateLabel(task.status))}</option>`)
    .join("");
  select.innerHTML = options || '<option value="">还没有任务</option>';
  select.disabled = !state.tasks.length;
}

function renderReportSummary(task) {
  const container = $("#reportSummary");
  if (!task) {
    container.innerHTML = '<div class="summary-wide">还没有任务。先到“提交任务”创建并提交一个任务。</div>';
    return;
  }
  const attempt = currentAttempt(task);
  const progress = progressInfo(attempt);
  container.innerHTML = `
    <div>任务<b>#${escapeHtml(task.task_id)} · ${escapeHtml(taskName(task))}</b></div>
    <div>业务状态<b>${escapeHtml(stateLabel(task.status))} · attempt ${escapeHtml(task.attempt)}</b></div>
    <div>当前执行<b>${attempt ? `#${escapeHtml(attempt.attempt)} / ${escapeHtml(attempt.status)}` : "—"}</b></div>
    <div>runner_id<b>${attempt && attempt.runner_id ? escapeHtml(attempt.runner_id) : "尚未绑定"}</b></div>
    <div>健康<b>${attempt ? escapeHtml(healthText(attempt.health)) : "—"}</b></div>
    <div>进度<b>${escapeHtml(progress.text)}</b></div>
    <div>最后 seq<b>${attempt ? escapeHtml(attempt.last_seq) : "—"}</b></div>
    <div>设备<b>${escapeHtml(attempt ? devicesText(attempt.devices) : "—")}</b></div>
    <div class="summary-wide">当前提示<b>${escapeHtml(taskPrompt(task))}</b></div>`;
}

function updateReportControls(task) {
  const active = activeExecution(task);
  const attempt = currentAttempt(task);
  const alloc = task && task.status === "ALLOCATED" && task.execution_token;
  $("#sendStart").disabled = !alloc;
  $("#sendHeartbeat").disabled = !active;
  $("#sendProgress").disabled = !active;
  $("#sendExit").disabled = !active;
  $("#resendLast").disabled = !task || !state.lastReports.has(task.task_id);
  $("#sendOldCallback").disabled = !task || task.attempt < 1;
  $("#cancelSelected").disabled = !task || !CANCELLABLE_STATUSES.has(task.status);
  $("#autoHeartbeat").disabled = !active;
  if (!active) {
    stopAutoHeartbeat(false);
    $("#autoHeartbeat").checked = false;
  } else {
    $("#autoHeartbeat").checked = state.autoHeartbeatTaskId === task.task_id;
  }
  if (!attempt) {
    $("#progressStep").value = "";
    $("#totalSteps").value = "";
  }
}

function renderReportPanel() {
  ensureReportSelection();
  const task = selectedReportTask();
  renderReportOptions();
  renderReportSummary(task);
  updateReportControls(task);
  const attempt = currentAttempt(task);
  const key = task ? `${task.task_id}:${task.attempt}:${task.status === "ALLOCATED" ? "alloc" : activeExecution(task) ? "active" : "other"}` : "none";
  if (state.reportRenderKey !== key) {
    state.reportRenderKey = key;
    if (task && task.status === "ALLOCATED") {
      ensureRunnerInput(task, true);
    } else {
      ensureRunnerInput(task, true);
    }
    if (attempt && activeExecution(task)) {
      $("#progressStep").value = String(Number(attempt.progress_step || 0) + 1);
      $("#totalSteps").value = attempt.total_steps === null || attempt.total_steps === undefined ? "" : String(attempt.total_steps);
    } else if (!attempt) {
      $("#progressStep").value = "";
      $("#totalSteps").value = "";
    }
  } else if (!attempt) {
    ensureRunnerInput(task, false);
  }
  const matchingOutcome = state.reportOutcome && state.reportOutcome.taskId === state.reportTaskId
    ? state.reportOutcome : null;
  renderReportOutcome(matchingOutcome);
}

function renderReportOutcome(outcome) {
  const element = $("#reportOutcome");
  if (!outcome) {
    element.className = "report-outcome";
    element.textContent = "发送上报后，这里显示当前任务快照与 accepted / idempotent / released 结果。";
    return;
  }
  element.className = `report-outcome ${outcome.tone || ""}`;
  element.innerHTML = `<b>${escapeHtml(outcome.title || "上报结果")}</b><br>${escapeHtml(outcome.message || "")}`;
}

function setReportOutcome(taskId, title, message, tone = "") {
  state.reportOutcome = { taskId, title, message, tone };
  if (state.activeTab === "report" && state.reportTaskId === taskId) {
    renderReportOutcome(state.reportOutcome);
  } else if (state.reportTaskId === taskId) {
    renderReportOutcome(state.reportOutcome);
  }
}

function replaceTask(detail) {
  if (!detail) return;
  const task = { ...detail };
  delete task.report;
  const index = state.tasks.findIndex((candidate) => candidate.task_id === task.task_id);
  if (index >= 0) {
    state.tasks[index] = task;
  } else {
    state.tasks.push(task);
  }
  state.details.delete(task.task_id);
  ensureReportSelection();
  renderAll();
  if (state.expandedTaskId === task.task_id) loadTaskDetail(task.task_id);
}

function queueReport(taskId, payloadOrBuilder, options = {}) {
  state.reportQueue = state.reportQueue.then(async () => {
    const task = taskById(taskId);
    if (!task) throw new Error("任务不存在");
    const payload = typeof payloadOrBuilder === "function" ? payloadOrBuilder(task) : payloadOrBuilder;
    if (!payload) throw new Error("当前任务状态不能发送该上报");
    const response = await api(`/api/tasks/${encodeURIComponent(taskId)}/report`, {
      method: "POST", body: JSON.stringify(payload),
    });
    if (options.remember !== false) state.lastReports.set(taskId, payload);
    if (response.report) {
      const warning = response.report.warning ? ` ${response.report.warning}` : "";
      const duplicate = response.report.idempotent ? " · 完全相同重发，返回当前快照" : "";
      setReportOutcome(taskId, options.title || "上报已接受",
        `${payload.kind} seq=${response.report.seq} accepted=${response.report.accepted} idempotent=${response.report.idempotent} released=${response.report.released}${duplicate}${warning}`,
        response.report.warning ? "warn" : "ok");
      if (!options.silent) {
        toast(`${options.title || "上报已接受"}${response.report.idempotent ? "（重复上报，未重复执行）" : ""}`);
      }
    }
    if (response.report && response.report.released) {
      // A release changes both task status and device occupancy. Fetch one
      // consistent /api/state snapshot instead of briefly showing the task as
      // terminal while its cards still look occupied.
      await loadState({ silent: true });
    } else {
      replaceTask(response);
    }
  }).catch((error) => {
    setReportOutcome(taskId, `${options.title || "上报"}被拒绝`, error.message, "error");
    if (!options.silent) toast(`上报被拒绝：${error.message}`, true);
    if (options.auto && error.status === 409) stopAutoHeartbeat(true);
  });
}

function reportBuilder(kind) {
  return (task) => {
    const attempt = currentAttempt(task);
    if (!attempt) throw new Error("当前任务没有执行记录");
    if (kind === "start") {
      if (task.status !== "ALLOCATED" || !task.execution_token) throw new Error("只有尚未认领的 ALLOCATED 任务可以 start");
      const runner = ($("#runnerId").value || "").trim();
      if (!runner) throw new Error("runner_id 不能为空");
      state.runnerDrafts.set(task.task_id, runner);
      return {
        kind: "start", attempt: attempt.attempt, seq: nextSeq(attempt),
        runner_id: runner, execution_token: task.execution_token,
      };
    }
    if (!activeExecution(task)) throw new Error("当前任务不在运行或停止中");
    const runner = attempt.runner_id;
    if (!runner) throw new Error("当前执行尚未绑定 runner_id");
    if (kind === "heartbeat") {
      return { kind: "heartbeat", attempt: attempt.attempt, seq: nextSeq(attempt), runner_id: runner };
    }
    if (kind === "progress") {
      const stepValue = $("#progressStep").value;
      const totalValue = $("#totalSteps").value;
      if (stepValue === "" || !Number.isFinite(Number(stepValue))) throw new Error("请输入进度步数");
      const payload = {
        kind: "progress", attempt: attempt.attempt, seq: nextSeq(attempt), runner_id: runner,
        progress_step: Math.max(0, Math.trunc(Number(stepValue))),
      };
      if (totalValue !== "" && Number.isFinite(Number(totalValue))) {
        payload.total_steps = Math.max(0, Math.trunc(Number(totalValue)));
      }
      return payload;
    }
    if (kind === "exit") {
      const payload = {
        kind: "exit", attempt: attempt.attempt, seq: nextSeq(attempt), runner_id: runner,
        exit_code: Math.trunc(numberOf($("#exitCode").value, 1)),
        termination_reason: ($("#exitReason").value || "process_group_exit").slice(0, 64),
        process_group_exited: $("#groupExited").checked,
      };
      return payload;
    }
    throw new Error("未知上报类型");
  };
}

function oldCallbackPayload(task) {
  if (!task || Number(task.attempt) < 1) return null;
  const attempts = (task.attempts || []).slice().sort((left, right) => left.attempt - right.attempt);
  const older = attempts.filter((attempt) => attempt.attempt < task.attempt).pop();
  if (older) {
    return {
      kind: "heartbeat", attempt: older.attempt, seq: nextSeq(older),
      runner_id: older.runner_id || "old-runner",
    };
  }
  const attempt = currentAttempt(task);
  if (!attempt) return null;
  return {
    kind: "heartbeat", attempt: attempt.attempt, seq: nextSeq(attempt),
    runner_id: `${attempt.runner_id || "runner"}-old`,
  };
}

function startAutoHeartbeat() {
  stopAutoHeartbeat(false);
  const task = selectedReportTask();
  if (!activeExecution(task)) {
    $("#autoHeartbeat").checked = false;
    toast("只有 RUNNING / STOPPING 任务可以开启自动心跳。", true);
    return;
  }
  state.autoHeartbeatTaskId = task.task_id;
  $("#autoHeartbeat").checked = true;
  const delay = Math.max(500, numberOf(state.thresholds.heartbeat_interval_seconds, 2) * 1000);
  queueReport(task.task_id, reportBuilder("heartbeat"), { title: "自动心跳", auto: true, silent: true });
  state.autoHeartbeatTimer = setInterval(() => {
    const current = selectedReportTask();
    if (!current || current.task_id !== state.autoHeartbeatTaskId || !activeExecution(current)) {
      stopAutoHeartbeat(true);
      return;
    }
    queueReport(current.task_id, reportBuilder("heartbeat"), { title: "自动心跳", auto: true, silent: true });
  }, delay);
}

function stopAutoHeartbeat(uncheck = true) {
  if (state.autoHeartbeatTimer) {
    clearInterval(state.autoHeartbeatTimer);
    state.autoHeartbeatTimer = null;
  }
  state.autoHeartbeatTaskId = null;
  if (uncheck) $("#autoHeartbeat").checked = false;
}

function selectReportTask(taskId, switchTab = false) {
  if (state.reportTaskId !== taskId) {
    stopAutoHeartbeat(true);
    state.reportRenderKey = null;
  }
  state.reportTaskId = taskId;
  if (switchTab) switchTab("report");
  renderReportPanel();
}

/* ---------- metrics ---------- */
async function loadMetrics(silent = false) {
  try {
    state.metrics = await api("/api/metrics");
    renderMetrics();
  } catch (error) {
    if (!silent) toast(`读取指标失败：${error.message}`, true);
  }
}

function emptyTable(message) {
  return `<div class="empty-table">${escapeHtml(message)}</div>`;
}

function metricSeconds(value) {
  return formatSeconds(numberOf(value), 3);
}

function renderMetrics() {
  const metrics = state.metrics;
  if (!metrics) return;
  const backoffs = metrics.backoffs || [];
  const requeues = metrics.requeues || [];
  const allocatedRequeues = requeues.filter((item) => item.allocated);
  const avgBackoff = backoffs.length ? backoffs.reduce((sum, item) => sum + numberOf(item.seconds), 0) / backoffs.length : 0;
  const avgRequeue = allocatedRequeues.length ? allocatedRequeues.reduce((sum, item) => sum + numberOf(item.waited_seconds), 0) / allocatedRequeues.length : 0;
  const gpu = metrics.gpu_seconds || { attempts: [], total_seconds: 0 };
  const firstQueue = metrics.first_queue || { items: [], count: 0 };
  const cards = [
    ["首次排队 P95", metricSeconds(firstQueue.p95_seconds), `${numberOf(firstQueue.count)} 个已启动任务`],
    ["首次排队平均", metricSeconds(firstQueue.average_seconds), `最大 ${metricSeconds(firstQueue.max_seconds)}`],
    ["累计 GPU·秒", numberOf(gpu.total_seconds).toFixed(2), `${(gpu.attempts || []).length} 次 attempt · 含当前占用`],
    ["退避样本", String(backoffs.length), `平均 ${metricSeconds(avgBackoff)}`],
    ["再排队样本", String(requeues.length), `已分配 ${allocatedRequeues.length} · 平均 ${metricSeconds(avgRequeue)}`],
    ["未启动任务", String((metrics.unstarted_tasks || []).length), "不混入首次排队均值"],
  ].map(([label, value, sub]) => `<div class="metric-card"><div class="label">${escapeHtml(label)}</div><div class="value small">${escapeHtml(value)}</div><div class="sub">${escapeHtml(sub)}</div></div>`).join("");
  $("#metricsCards").className = "metrics-grid five";
  $("#metricsCards").innerHTML = cards;

  const firstRows = (firstQueue.items || []).map((item) => `<tr>
    <td>#${escapeHtml(item.task_id)}</td><td>${escapeHtml(item.name || "—")}</td>
    <td>${escapeHtml(stateLabel(item.status))}</td><td>${escapeHtml(metricSeconds(item.seconds))}</td>
    <td>${escapeHtml(formatDateTimeLong(item.first_waiting_at))}</td><td>${escapeHtml(formatDateTimeLong(item.first_allocated_at))}</td>
  </tr>`).join("");
  $("#firstQueueTable").innerHTML = firstRows ? `<table class="mini-table"><thead><tr><th>任务</th><th>名称</th><th>当前状态</th><th>首次排队</th><th>首次 WAITING</th><th>首次 ALLOCATED</th></tr></thead><tbody>${firstRows}</tbody></table>` : emptyTable("还没有从首次等待进入首次分配的任务。");

  const backoffRows = backoffs.map((item) => `<tr><td>#${escapeHtml(item.task_id)}</td><td>${escapeHtml(item.failed_attempt)}</td><td>${escapeHtml(formatDateTimeLong(item.released_at))}</td><td>${escapeHtml(formatDateTimeLong(item.retry_at))}</td><td>${escapeHtml(metricSeconds(item.seconds))}</td></tr>`).join("");
  const requeueRows = requeues.map((item) => `<tr><td>#${escapeHtml(item.task_id)}</td><td>${escapeHtml(item.attempt)}</td><td>${escapeHtml(formatDateTimeLong(item.entered_at))}</td><td>${item.allocated ? "已分配" : "仍在等待"}</td><td>${escapeHtml(metricSeconds(item.waited_seconds))}</td></tr>`).join("");
  $("#retryMetrics").innerHTML = `
    <h3>失败退避（失败确认 → retry_at）</h3>
    ${backoffRows ? `<table class="mini-table"><thead><tr><th>任务</th><th>失败 attempt</th><th>失败确认</th><th>到期</th><th>退避</th></tr></thead><tbody>${backoffRows}</tbody></table>` : emptyTable("暂无退避记录。")}
    <h3 style="margin-top:16px">到期再排队（retry_at 入队 → 下一次分卡）</h3>
    ${requeueRows ? `<table class="mini-table"><thead><tr><th>任务</th><th>目标 attempt</th><th>入队</th><th>状态</th><th>等待</th></tr></thead><tbody>${requeueRows}</tbody></table>` : emptyTable("暂无重试再排队记录。")}`;

  const gpuRows = (gpu.attempts || []).map((item) => `<tr>
    <td>#${escapeHtml(item.task_id)}</td><td>${escapeHtml(item.attempt)}</td><td>${escapeHtml(item.gpu_count)}</td>
    <td>${escapeHtml(formatDateTimeLong(item.allocated_at))}</td><td>${item.released_at ? escapeHtml(formatDateTimeLong(item.released_at)) : "占用中"}</td>
    <td>${numberOf(item.gpu_seconds).toFixed(2)}</td><td>${item.active ? "是" : "否"}</td>
  </tr>`).join("");
  $("#gpuMetrics").innerHTML = gpuRows ? `<table class="mini-table"><thead><tr><th>任务</th><th>attempt</th><th>卡数</th><th>分卡</th><th>还卡</th><th>GPU·秒</th><th>当前占用</th></tr></thead><tbody>${gpuRows}</tbody></table>` : emptyTable("暂无执行记录。");

  const unstartedRows = (metrics.unstarted_tasks || []).map((item) => `<tr>
    <td>#${escapeHtml(item.task_id)}</td><td>${escapeHtml(item.name || "—")}</td><td>${escapeHtml(stateLabel(item.status))}</td>
    <td>${escapeHtml(item.queue_no ?? "—")}</td><td>${escapeHtml(formatDateTime(item.retry_at))}</td><td>${item.waiting_seconds === null || item.waiting_seconds === undefined ? "—" : escapeHtml(metricSeconds(item.waiting_seconds))}</td>
  </tr>`).join("");
  $("#unstartedMetrics").innerHTML = unstartedRows ? `<table class="mini-table"><thead><tr><th>任务</th><th>名称</th><th>状态</th><th>队号</th><th>retry_at</th><th>已等待</th></tr></thead><tbody>${unstartedRows}</tbody></table>` : emptyTable("所有任务至少进入过一次执行。");
}

/* ---------- drafts ---------- */
function readFileBase64(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      const value = String(reader.result || "");
      const comma = value.indexOf(",");
      resolve(comma >= 0 ? value.slice(comma + 1) : value);
    };
    reader.onerror = () => reject(new Error(`无法读取文件 ${file.name}`));
    reader.readAsDataURL(file);
  });
}

async function buildDraftInput() {
  let files = [];
  const selected = Array.from($("#codeFiles").files || []);
  if (selected.length > 0) {
    for (const file of selected) {
      files.push({
        path: file.webkitRelativePath || file.name,
        content_base64: await readFileBase64(file),
      });
    }
  } else {
    const code = $("#codeText").value;
    if (!code.trim()) throw new Error("请填写训练代码或选择代码文件");
    files = [{ path: $("#draftEntrypoint").value.trim() || "train.py", content_base64: btoa(unescape(encodeURIComponent(code))) }];
  }
  let config;
  try {
    config = JSON.parse($("#configText").value);
  } catch (_) {
    throw new Error("配置不是合法 JSON");
  }
  return {
    entrypoint: $("#draftEntrypoint").value.trim() || "train.py",
    config,
    files,
  };
}

async function createDraftOnly() {
  const name = $("#draftName").value.trim() || `demo-${new Date().toLocaleTimeString("zh-CN", { hour12: false })}`;
  const created = await api("/api/tasks", { method: "POST", body: JSON.stringify({ name }) });
  state.draftTaskId = created.task_id;
  state.submitKeys.delete(created.task_id);
  $("#draftStatus").textContent = `草稿 #${created.task_id} 已创建。现在保存代码/配置，然后提交分析。`;
  await loadState({ silent: true });
  return created;
}

async function saveDraftOnly() {
  if (!state.draftTaskId) await createDraftOnly();
  const input = await buildDraftInput();
  const saved = await api(`/api/tasks/${encodeURIComponent(state.draftTaskId)}/draft`, {
    method: "PUT", body: JSON.stringify(input),
  });
  $("#draftStatus").textContent = `草稿 #${saved.task_id} 已保存，代码文件和配置已冻结到草稿。`;
  await loadState({ silent: true });
  return saved;
}

async function submitDraftOnly() {
  if (!state.draftTaskId) await createDraftOnly();
  const existing = taskById(state.draftTaskId);
  if (!existing || existing.status === "CREATED") await saveDraftOnly();
  const key = state.submitKeys.get(state.draftTaskId) || `submit-ui-${state.draftTaskId}-${Date.now()}`;
  state.submitKeys.set(state.draftTaskId, key);
  const submitted = await api(`/api/tasks/${encodeURIComponent(state.draftTaskId)}/submit`, {
    method: "POST", body: "{}", headers: { "Idempotency-Key": key },
  });
  $("#draftStatus").textContent = `任务 #${submitted.task_id} 已提交（幂等键 ${key}）。分析器完成后会进入等待队列并触发分配器唤醒。`;
  state.reportTaskId = submitted.task_id;
  state.reportRenderKey = null;
  await loadState({ silent: true });
  switchTab("tasks");
  return submitted;
}

async function withBusy(button, task) {
  const original = button.disabled;
  button.disabled = true;
  try {
    await task();
  } catch (error) {
    toast(error.message, true);
  } finally {
    button.disabled = original;
  }
}

/* ---------- rendering orchestration ---------- */
function renderAll() {
  renderHeader();
  renderNodes();
  renderWaitingQueue();
  renderTasks();
  renderReportOptions();
  renderReportPanel();
  renderLiveEvents();
  if (state.activeTab === "metrics" && state.metrics) renderMetrics();
  if (state.expandedTaskId) {
    const detail = state.details.get(state.expandedTaskId);
    if (detail) renderTasks();
  }
}

function collapseDetails(taskId) {
  if (state.expandedTaskId === taskId) state.expandedTaskId = null;
  renderTasks();
}

async function toggleDetails(taskId) {
  if (state.expandedTaskId === taskId) {
    collapseDetails(taskId);
  } else {
    state.expandedTaskId = taskId;
    state.details.delete(taskId);
    renderTasks();
    await loadTaskDetail(taskId);
  }
}

/* ---------- events and wiring ---------- */
$$(".tab").forEach((button) => button.addEventListener("click", () => switchTab(button.dataset.tab)));

$("#refreshState").addEventListener("click", () => withBusy($("#refreshState"), async () => {
  await loadState({ silent: false });
  toast("任务快照已刷新。");
}));

$("#taskRows").addEventListener("click", (event) => {
  const button = event.target.closest("button[data-action]");
  if (!button) return;
  const taskId = Number(button.dataset.taskId);
  const task = taskById(taskId);
  if (button.dataset.action === "details") {
    toggleDetails(taskId);
    return;
  }
  if (button.dataset.action === "report") {
    selectReportTask(taskId, true);
    return;
  }
  if (button.dataset.action === "cancel") {
    withBusy(button, async () => {
      await api(`/api/tasks/${encodeURIComponent(taskId)}/cancel`, { method: "POST", body: "{}" });
      toast(task && task.status === "RUNNING" ? "停止请求已记录，GPU 保留到进程组退出确认。" : "任务已取消。");
      await loadState({ silent: true });
    });
  }
});

$("#reportTask").addEventListener("change", (event) => selectReportTask(Number(event.target.value)));
$("#runnerId").addEventListener("input", (event) => {
  if (state.reportTaskId) state.runnerDrafts.set(state.reportTaskId, event.target.value);
});

$("#sendStart").addEventListener("click", () => withBusy($("#sendStart"), async () => {
  const task = selectedReportTask();
  queueReport(task.task_id, reportBuilder("start"), { title: "start 认领" });
}));
$("#sendHeartbeat").addEventListener("click", () => withBusy($("#sendHeartbeat"), async () => {
  const task = selectedReportTask();
  queueReport(task.task_id, reportBuilder("heartbeat"), { title: "heartbeat" });
}));
$("#sendProgress").addEventListener("click", () => withBusy($("#sendProgress"), async () => {
  const task = selectedReportTask();
  queueReport(task.task_id, reportBuilder("progress"), { title: "progress" });
}));
$("#sendExit").addEventListener("click", () => withBusy($("#sendExit"), async () => {
  const task = selectedReportTask();
  queueReport(task.task_id, reportBuilder("exit"), { title: "exit" });
}));
$("#resendLast").addEventListener("click", () => withBusy($("#resendLast"), async () => {
  const task = selectedReportTask();
  const payload = state.lastReports.get(task.task_id);
  if (!payload) throw new Error("还没有可重发的上报");
  queueReport(task.task_id, payload, { title: "重发上次上报", remember: false });
}));
$("#sendOldCallback").addEventListener("click", () => withBusy($("#sendOldCallback"), async () => {
  const task = selectedReportTask();
  const payload = oldCallbackPayload(task);
  if (!payload) throw new Error("当前任务没有可伪造的旧回调");
  queueReport(task.task_id, payload, { title: "旧回调", remember: false });
}));
$("#cancelSelected").addEventListener("click", () => withBusy($("#cancelSelected"), async () => {
  const task = selectedReportTask();
  await api(`/api/tasks/${encodeURIComponent(task.task_id)}/cancel`, { method: "POST", body: "{}" });
  setReportOutcome(task.task_id, "取消请求已接受", task.status === "RUNNING" ? "任务转为 STOPPING，GPU 仍保留，等待 exit 确认。" : "任务已进入取消状态。", "warn");
  await loadState({ silent: true });
}));

$("#autoHeartbeat").addEventListener("change", (event) => {
  if (event.target.checked) startAutoHeartbeat();
  else stopAutoHeartbeat(true);
});

$("#createDraft").addEventListener("click", () => withBusy($("#createDraft"), createDraftOnly));
$("#saveDraft").addEventListener("click", () => withBusy($("#saveDraft"), saveDraftOnly));
$("#submitTask").addEventListener("click", () => withBusy($("#submitTask"), submitDraftOnly));
$("#quickSubmit").addEventListener("click", () => withBusy($("#quickSubmit"), async () => {
  state.draftTaskId = null;
  state.submitKeys.clear();
  await createDraftOnly();
  await saveDraftOnly();
  await submitDraftOnly();
}));

/* ---------- boot ---------- */
async function boot() {
  $("#codeText").value = DEFAULT_CODE;
  $("#configText").value = DEFAULT_CONFIG;
  $("#draftName").value = "";
  setConnection("pending", "正在连接事件流");
  renderReportOutcome(null);
  await loadState({ resetCursor: true, silent: false });
  connectSSE(state.cursor);
  setInterval(() => {
    if (state.activeTab === "tasks") {
      renderHeader();
      renderWaitingQueue();
      renderTasks();
    }
    if (state.activeTab === "report" && state.reportTaskId) {
      const task = selectedReportTask();
      renderReportSummary(task);
      renderReportPanel();
    }
  }, 1000);
}

boot().catch((error) => {
  toast(`前端初始化失败：${error.message}`, true);
  setConnection("offline", "初始化失败");
});
