const $ = (selector) => document.querySelector(selector);
const $$ = (selector) => Array.from(document.querySelectorAll(selector));

const POLICY_LABEL = {
  fifo: "FIFO",
  greedy_backfill: "贪心回填",
  reservation_backfill: "队首预留 + 回填",
};
const TYPE_COLOR = { training: "#163f66", eval: "#2f9a86", other: "#d18a2d" };

const state = {
  simTasks: [],
  simResults: [],
  selectedPolicy: null,
  selectedTask: null,
  control: null,
  activeTab: "simulate",
  toastTimer: null,
};

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

function numberOf(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function formatTime(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) return "—";
  return Number.isInteger(number) ? String(number) : number.toFixed(1);
}

function toast(message, isError = false) {
  const element = $("#toast");
  element.textContent = message;
  element.className = `toast show${isError ? " error" : ""}`;
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => element.classList.remove("show"), 3600);
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  const text = await response.text();
  let payload = null;
  if (text) {
    try { payload = JSON.parse(text); } catch (_) { payload = text; }
  }
  if (!response.ok) {
    const detail = payload && payload.detail
      ? (typeof payload.detail === "string" ? payload.detail : JSON.stringify(payload.detail))
      : `HTTP ${response.status}`;
    throw new Error(detail);
  }
  return payload;
}

/* ---------- tabs ---------- */
function switchTab(name) {
  state.activeTab = name;
  $$(".tab").forEach((button) => button.classList.toggle("active", button.dataset.tab === name));
  $$(".tab-panel").forEach((panel) => panel.classList.toggle("active", panel.id === `tab-${name}`));
  if (name === "control" && !state.control) loadControl().catch((error) => toast(error.message, true));
}

$$(".tab").forEach((button) => {
  button.addEventListener("click", () => switchTab(button.dataset.tab));
});

/* ---------- simulation task editor ---------- */
function renderSimTasks() {
  const body = $("#simTaskRows");
  if (!state.simTasks.length) {
    body.innerHTML = '<tr><td colspan="6" class="empty-state">还没有任务，点击“载入五任务示例”或“添加任务”。</td></tr>';
    return;
  }
  body.innerHTML = state.simTasks.map((task, index) => `
    <tr data-index="${index}">
      <td><input class="id-input" data-field="task_id" value="${escapeHtml(task.task_id)}" /></td>
      <td><input class="short" data-field="arrival_time" type="number" min="0" step="1" value="${task.arrival_time}" /></td>
      <td><input class="short" data-field="gpu_count" type="number" min="1" max="16" value="${task.gpu_count}" /></td>
      <td><input class="short" data-field="duration" type="number" min="0.1" value="${task.duration}" /></td>
      <td>
        <select data-field="task_type">
          <option value="eval"${task.task_type === "eval" ? " selected" : ""}>eval</option>
          <option value="training"${task.task_type === "training" ? " selected" : ""}>training</option>
          <option value="other"${task.task_type === "other" ? " selected" : ""}>other</option>
        </select>
      </td>
      <td><button class="danger" data-action="remove-task">删除</button></td>
    </tr>`).join("");
}

$("#simTaskRows").addEventListener("input", (event) => {
  const input = event.target.closest("[data-field]");
  if (!input) return;
  const row = input.closest("tr");
  const task = state.simTasks[Number(row.dataset.index)];
  if (!task) return;
  const field = input.dataset.field;
  task[field] = ["arrival_time", "gpu_count", "duration"].includes(field)
    ? numberOf(input.value)
    : input.value;
});

$("#simTaskRows").addEventListener("click", (event) => {
  if (event.target.dataset.action !== "remove-task") return;
  const row = event.target.closest("tr");
  state.simTasks.splice(Number(row.dataset.index), 1);
  renderSimTasks();
});

$("#addTask").addEventListener("click", () => {
  state.simTasks.push({
    task_id: `T${state.simTasks.length + 1}`,
    arrival_time: 0,
    gpu_count: 1,
    duration: 10,
    task_type: "eval",
  });
  renderSimTasks();
});

$("#clearTasks").addEventListener("click", () => {
  state.simTasks = [];
  state.simResults = [];
  state.selectedPolicy = null;
  renderSimTasks();
  $("#simMetrics").innerHTML = '<div class="metrics-empty">运行仿真后显示 P50 / P95、分卡型指标与 makespan。</div>';
  $("#policyTabs").innerHTML = "";
  $("#timelineWrap").innerHTML = '<div class="empty-state">先运行一次仿真。</div>';
  $("#taskDetail").textContent = "点击时间轴上的任务块查看排队与运行信息。";
});

async function loadFiveTask() {
  const scenario = await api("/api/scenarios/five-task");
  state.simTasks = scenario.tasks.map((task) => ({ ...task }));
  $("#simNodes").value = scenario.nodes.length;
  $("#simGpus").value = scenario.nodes[0].gpu_count;
  renderSimTasks();
  toast("已载入五任务示例：队首 4 卡训练 + 两项单卡评测。");
}

$("#loadFive").addEventListener("click", () => loadFiveTask().catch((error) => toast(error.message, true)));

/* ---------- simulation execution ---------- */
function selectedPolicies() {
  return $$(".policy:checked").map((input) => input.value);
}

$("#runSimulation").addEventListener("click", async () => {
  const policies = selectedPolicies();
  if (!state.simTasks.length) { toast("请先添加任务或载入五任务示例。", true); return; }
  if (!policies.length) { toast("至少选择一个调度策略。", true); return; }
  const tasks = state.simTasks.map((task, index) => ({
    task_id: task.task_id || `task-${index + 1}`,
    arrival_time: numberOf(task.arrival_time),
    gpu_count: numberOf(task.gpu_count),
    duration: numberOf(task.duration),
    task_type: task.task_type || "eval",
  }));
  try {
    const payload = await api("/api/simulate", {
      method: "POST",
      body: JSON.stringify({
        nodes: numberOf($("#simNodes").value, 3),
        gpus_per_node: numberOf($("#simGpus").value, 4),
        tasks,
        policies,
      }),
    });
    state.simResults = payload.results;
    state.selectedPolicy = state.simResults.some((item) => item.policy === "reservation_backfill")
      ? "reservation_backfill" : state.simResults[0].policy;
    state.selectedTask = null;
    renderSimulation();
    toast(`仿真完成：${tasks.length} 个任务，${state.simResults.length} 个策略。`);
  } catch (error) { toast(error.message, true); }
});

function renderSimulation() {
  renderPolicyTabs();
  renderSimulationMetrics();
  const result = currentSimResult();
  if (result) {
    renderTimeline(result);
    $("#taskDetail").textContent = "点击时间轴上的任务块查看排队与运行信息。";
  }
}

function currentSimResult() {
  return state.simResults.find((item) => item.policy === state.selectedPolicy) || null;
}

function renderPolicyTabs() {
  const container = $("#policyTabs");
  container.innerHTML = state.simResults.map((item) => `
    <button data-policy="${item.policy}" class="${item.policy === state.selectedPolicy ? "active" : ""}">
      ${POLICY_LABEL[item.policy] || item.policy}
    </button>`).join("");
  container.querySelectorAll("button").forEach((button) => {
    button.onclick = () => {
      state.selectedPolicy = button.dataset.policy;
      state.selectedTask = null;
      renderSimulation();
    };
  });
}

function renderSimulationMetrics() {
  const container = $("#simMetrics");
  if (!state.simResults.length) {
    container.innerHTML = '<div class="metrics-empty">运行仿真后显示 P50 / P95、分卡型指标与 makespan。</div>';
    return;
  }
  const selected = currentSimResult();
  const metrics = selected.metrics;
  const cards = `
    <div class="metrics-grid">
      <div class="metric-card"><div class="label">P95 排队时间</div><div class="value">${formatTime(metrics.p95_queue)}</div><div class="sub">全任务 · 分钟</div></div>
      <div class="metric-card"><div class="label">4-GPU P95</div><div class="value">${formatTime(metrics.p95_by_gpu_count["4"] ?? 0)}</div><div class="sub">训练任务 · 分钟</div></div>
      <div class="metric-card"><div class="label">Makespan</div><div class="value">${formatTime(metrics.makespan)}</div><div class="sub">分钟</div></div>
      <div class="metric-card"><div class="label">GPU 利用率</div><div class="value">${(metrics.gpu_utilization * 100).toFixed(1)}%</div><div class="sub">实际占用 / 总容量</div></div>
      <div class="metric-card"><div class="label">P50</div><div class="value">${formatTime(metrics.p50_queue)}</div><div class="sub">分钟</div></div>
      <div class="metric-card"><div class="label">平均排队</div><div class="value">${formatTime(metrics.mean_queue)}</div><div class="sub">分钟</div></div>
    </div>`;
  const rows = state.simResults.map((item) => {
    const m = item.metrics;
    return `<tr class="${item.policy === state.selectedPolicy ? "best" : ""}">
      <td>${POLICY_LABEL[item.policy] || item.policy}</td>
      <td>${formatTime(m.p50_queue)}</td>
      <td>${formatTime(m.p95_queue)}</td>
      <td>${formatTime(m.p95_by_gpu_count["4"] ?? 0)}</td>
      <td>${formatTime(m.p95_by_gpu_count["1"] ?? 0)}</td>
      <td>${formatTime(m.makespan)}</td>
      <td>${(m.gpu_utilization * 100).toFixed(1)}%</td>
    </tr>`;
  }).join("");
  container.innerHTML = `${cards}
    <div class="table-scroll" style="margin-top:12px">
      <table class="comparison-table"><thead><tr><th>策略</th><th>P50</th><th>P95</th><th>4-GPU P95</th><th>1-GPU P95</th><th>Makespan</th><th>利用率</th></tr></thead><tbody>${rows}</tbody></table>
    </div>`;
}

/* ---------- SVG timeline ---------- */
function niceStep(max) {
  if (max <= 0) return 1;
  const raw = max / 8;
  const power = 10 ** Math.floor(Math.log10(raw || 1));
  const fraction = raw / power;
  const nice = fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 5 ? 5 : 10;
  return nice * power;
}

function renderTimeline(result) {
  const wrap = $("#timelineWrap");
  const nodes = result.nodes;
  const tasks = result.tasks;
  const hasReservations = tasks.some((task) => task.reserved);
  const totalGpus = nodes.reduce((sum, node) => sum + node.gpu_count, 0);
  if (!tasks.length) { wrap.innerHTML = '<div class="empty-state">没有可显示的任务。</div>'; return; }
  const makespan = Math.max(1, result.metrics.makespan);
  const left = 126;
  const top = 32;
  const rowHeight = 26;
  const scale = Math.max(2, Math.min(24, 1000 / makespan));
  const width = Math.max(980, left + makespan * scale + 36);
  const height = top + totalGpus * rowHeight + 22;
  const tickStep = niceStep(makespan);
  const ticks = [];
  for (let time = 0; time <= makespan + tickStep * 0.25; time += tickStep) ticks.push(time);
  const rowIndex = new Map();
  let row = 0;
  nodes.forEach((node) => {
    for (let gpu = 0; gpu < node.gpu_count; gpu += 1) {
      rowIndex.set(`${node.node_id}:${gpu}`, row);
      row += 1;
    }
  });
  let svg = `<svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-label="GPU 占用时间轴">`;
  svg += `<rect x="0" y="0" width="${width}" height="${height}" fill="#fbfcfd"/>`;
  ticks.forEach((time) => {
    const x = left + time * scale;
    svg += `<line x1="${x}" y1="${top - 5}" x2="${x}" y2="${height - 12}" stroke="#e5ebf0" stroke-width="1"/>`;
    svg += `<text x="${x}" y="${top - 11}" text-anchor="middle" font-size="10" fill="#718296">${formatTime(time)}</text>`;
  });
  let cursor = 0;
  nodes.forEach((node) => {
    for (let gpu = 0; gpu < node.gpu_count; gpu += 1) {
      const y = top + cursor * rowHeight;
      svg += `<rect x="0" y="${y}" width="${width}" height="${rowHeight}" fill="${cursor % 2 === 0 ? "#ffffff" : "#f6f8fa"}" opacity=".5"/>`;
      svg += `<text x="8" y="${y + 17}" font-size="10" fill="#516476">${escapeHtml(node.node_id)} · GPU ${gpu}</text>`;
      cursor += 1;
    }
  });
  tasks.forEach((task) => {
    for (const gpu of task.gpu_indices) {
      const index = rowIndex.get(`${task.node_id}:${gpu}`);
      if (index === undefined) continue;
      const x = left + task.start_time * scale;
      const blockWidth = Math.max(3, (task.end_time - task.start_time) * scale);
      const y = top + index * rowHeight + 3;
      const selected = state.selectedTask === task.task_id;
      const color = TYPE_COLOR[task.task_type] || TYPE_COLOR.other;
      svg += `<rect class="task-block" data-task-id="${escapeHtml(task.task_id)}" x="${x}" y="${y}" width="${blockWidth}" height="${rowHeight - 6}" rx="4" fill="${color}" stroke="${selected ? "#f59f00" : "#ffffff"}" stroke-width="${selected ? 2.5 : 1}" opacity="${selected ? 1 : .92}"><title>${escapeHtml(task.task_id)} · ${escapeHtml(POLICY_LABEL[result.policy])} · GPU ${gpu} · ${formatTime(task.start_time)}–${formatTime(task.end_time)}</title></rect>`;
      if (blockWidth > 34) {
        svg += `<text x="${x + 5}" y="${y + 13}" font-size="9" fill="#ffffff" pointer-events="none">${escapeHtml(task.task_id)}</text>`;
      }
      if (task.reserved) {
        svg += `<rect x="${x}" y="${y}" width="${blockWidth}" height="${rowHeight - 6}" rx="5" fill="none" stroke="#9b5a0b" stroke-width="1.6" stroke-dasharray="5 3" pointer-events="none"><title>曾作为队首预留的任务</title></rect>`;
      }
    }
  });
  svg += `<line x1="${left}" y1="${top - 5}" x2="${left}" y2="${height - 12}" stroke="#c3d0dc" stroke-width="1"/>`;
  svg += `<text x="${left + 8}" y="${height - 6}" font-size="9" fill="#718296">time (minutes)</text>`;
  svg += "</svg>";
  const reservationLegend = hasReservations
    ? '<span class="reservation-legend">虚线框：曾作为队首预留的任务</span>'
    : "";
  wrap.innerHTML = svg + `<div class="legend"><span style="--dot:${TYPE_COLOR.training}">4-GPU training</span><span style="--dot:${TYPE_COLOR.eval}">1-GPU eval</span><span style="--dot:${TYPE_COLOR.other}">other</span>${reservationLegend}</div>`;
  wrap.querySelectorAll(".task-block").forEach((block) => {
    block.addEventListener("click", () => {
      state.selectedTask = block.dataset.taskId;
      const task = tasks.find((item) => item.task_id === state.selectedTask);
      if (task) showTaskDetail(task);
      renderTimeline(result);
    });
  });
}

function showTaskDetail(task) {
  const type = task.task_type === "training" ? "4-GPU 训练" : task.task_type === "eval" ? "1-GPU 评测" : "其他任务";
  const comparisons = state.simResults
    .map((result) => {
      const match = result.tasks.find((item) => item.task_id === task.task_id);
      return match
        ? `${POLICY_LABEL[result.policy] || result.policy} ${formatTime(match.start_time)}`
        : null;
    })
    .filter(Boolean);
  const comparison = comparisons.length > 1
    ? ` · 各策略启动：${comparisons.join(" / ")} 分钟`
    : "";
  const reserved = task.reserved ? " · 曾作为队首预留" : "";
  $("#taskDetail").innerHTML = `<b>${escapeHtml(task.task_id)}</b>（${type}） · 到达 ${formatTime(task.arrival_time)} · 启动 ${formatTime(task.start_time)} · 结束 ${formatTime(task.end_time)} · 排队 <b>${formatTime(task.queue_time)}</b> 分钟 · 节点 <b>${escapeHtml(task.node_id)}</b> · GPU ${task.gpu_indices.join(", ")} · 运行 ${formatTime(task.duration)} 分钟${comparison}${reserved}`;
}

/* ---------- benchmark ---------- */
function renderBenchmarkChart(results) {
  if (!results.length) return "";
  const width = 860;
  const height = 286;
  const left = 56;
  const right = 20;
  const top = 26;
  const bottom = 54;
  const plotWidth = width - left - right;
  const plotHeight = height - top - bottom;
  const series = [
    { label: "整体 P95", color: "#2f6fb0", value: (metrics) => Number(metrics.p95_queue) || 0 },
    { label: "4-GPU P95", color: "#d97706", value: (metrics) => Number(metrics.p95_by_gpu_count?.["4"]) || 0 },
  ];
  const values = results.flatMap((item) => series.map((metric) => metric.value(item.metrics)));
  const yMax = Math.max(1, Math.ceil((Math.max(1, ...values) * 1.1) / 10) * 10);
  const groupWidth = plotWidth / results.length;
  const barWidth = Math.min(36, groupWidth * 0.18);
  const gap = 10;
  const pairWidth = barWidth * series.length + gap * (series.length - 1);
  let svg = `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="各策略整体 P95 与 4-GPU P95 对比柱状图">`;
  for (let tick = 0; tick <= 4; tick += 1) {
    const value = (yMax * tick) / 4;
    const y = top + plotHeight - (value / yMax) * plotHeight;
    svg += `<line x1="${left}" y1="${y}" x2="${width - right}" y2="${y}" stroke="#e5ebf0" stroke-width="1"/>`;
    svg += `<text x="${left - 8}" y="${y + 4}" text-anchor="end" font-size="10" fill="#718296">${formatTime(value)}</text>`;
  }
  results.forEach((item, index) => {
    const center = left + groupWidth * index + groupWidth / 2;
    const pairStart = center - pairWidth / 2;
    series.forEach((metric, seriesIndex) => {
      const value = metric.value(item.metrics);
      const barHeight = Math.max(1, (value / yMax) * plotHeight);
      const x = pairStart + seriesIndex * (barWidth + gap);
      const y = top + plotHeight - barHeight;
      svg += `<rect x="${x}" y="${y}" width="${barWidth}" height="${barHeight}" rx="3" fill="${metric.color}"><title>${escapeHtml(POLICY_LABEL[item.policy] || item.policy)} · ${metric.label} ${formatTime(value)} 分钟</title></rect>`;
      svg += `<text x="${x + barWidth / 2}" y="${y - 5}" text-anchor="middle" font-size="10" fill="#516476">${formatTime(value)}</text>`;
    });
    svg += `<text x="${center}" y="${height - 24}" text-anchor="middle" font-size="11" fill="#516476">${escapeHtml(POLICY_LABEL[item.policy] || item.policy)}</text>`;
  });
  svg += `<line x1="${left}" y1="${top + plotHeight}" x2="${width - right}" y2="${top + plotHeight}" stroke="#c3d0dc" stroke-width="1"/>`;
  svg += "</svg>";
  return svg;
}

$("#runBenchmark").addEventListener("click", async () => {
  const button = $("#runBenchmark");
  button.disabled = true;
  try {
    const payload = await api("/api/benchmark", {
      method: "POST",
      body: JSON.stringify({
        n_tasks: numberOf($("#benchN").value, 2000),
        seed: numberOf($("#benchSeed").value, 2026),
        mean_interarrival: numberOf($("#benchMean").value, 5.8),
      }),
    });
    renderBenchmark(payload);
    toast(`基准计算完成：${payload.config.n_tasks} 个任务，回放耗时 ${Number(payload.elapsed_ms || 0).toFixed(2)} ms`);
  } catch (error) { toast(error.message, true); }
  finally { button.disabled = false; }
});

function renderBenchmark(payload) {
  const config = payload.config;
  const totalElapsed = Number(payload.elapsed_ms || 0);
  $("#benchConfig").textContent = `${config.n_tasks} 任务 · seed ${config.seed} · ${config.nodes}×${config.gpus_per_node} GPU · mean arrival ${config.mean_interarrival} min`;
  const rows = payload.results.map((item) => {
    const m = item.metrics;
    return `<tr class="${item.policy === "reservation_backfill" ? "best" : ""}">
      <td>${POLICY_LABEL[item.policy] || item.policy}</td>
      <td>${formatTime(m.p50_queue)}</td>
      <td>${formatTime(m.p95_queue)}</td>
      <td>${formatTime(m.p95_by_gpu_count["4"] ?? 0)}</td>
      <td>${formatTime(m.p95_by_gpu_count["1"] ?? 0)}</td>
      <td>${formatTime(m.makespan)}</td>
      <td>${(m.gpu_utilization * 100).toFixed(1)}%</td>
      <td>${Number(item.elapsed_ms || 0).toFixed(2)}</td>
    </tr>`;
  }).join("");
  const fifo = payload.results.find((item) => item.policy === "fifo");
  const greedy = payload.results.find((item) => item.policy === "greedy_backfill");
  const reservation = payload.results.find((item) => item.policy === "reservation_backfill");
  let note = "";
  if (fifo && reservation) {
    const reduction = ((fifo.metrics.p95_queue - reservation.metrics.p95_queue) / fifo.metrics.p95_queue * 100).toFixed(1);
    note += `<p class="hint">队首预留回填相对 FIFO：整体 P95 ${formatTime(fifo.metrics.p95_queue)} → ${formatTime(reservation.metrics.p95_queue)} 分钟，降低 ${reduction}%。</p>`;
  }
  if (greedy && reservation) {
    const reduction = ((greedy.metrics.p95_by_gpu_count["4"] - reservation.metrics.p95_by_gpu_count["4"]) / greedy.metrics.p95_by_gpu_count["4"] * 100).toFixed(1);
    note += `<p class="hint">四卡任务相对贪心回填：P95 ${formatTime(greedy.metrics.p95_by_gpu_count["4"])} → ${formatTime(reservation.metrics.p95_by_gpu_count["4"])} 分钟，降低 ${reduction}%。</p>`;
  }
  $("#benchResults").className = "";
  $("#benchResults").innerHTML = `
    <p class="hint benchmark-timing">本次回放耗时 <b>${totalElapsed.toFixed(2)} ms</b>（${payload.results.length} 个策略合计，不含任务生成）</p>
    <div class="metrics-grid">
      ${payload.results.map((item) => `<div class="metric-card"><div class="label">${POLICY_LABEL[item.policy]}</div><div class="value">${formatTime(item.metrics.p95_queue)}</div><div class="sub">整体 P95 · 生成自 ${config.n_tasks} 任务</div></div>`).join("")}
    </div>
    <div class="bench-chart">
      <div class="card-head"><h2>排队时间对比</h2><span class="muted">分钟</span></div>
      ${renderBenchmarkChart(payload.results)}
      <div class="legend"><span style="--dot:#2f6fb0">整体 P95</span><span style="--dot:#d97706">4-GPU P95</span></div>
    </div>
    <div class="table-scroll" style="margin-top:12px">
      <table class="comparison-table"><thead><tr><th>策略</th><th>P50</th><th>P95</th><th>4-GPU P95</th><th>1-GPU P95</th><th>Makespan</th><th>利用率</th><th>耗时(ms)</th></tr></thead><tbody>${rows}</tbody></table>
    </div>${note}`;
}

/* ---------- control plane ---------- */
async function loadControl() {
  const payload = await api("/api/control/state");
  state.control = payload;
  renderNodes();
  renderControlTasks();
  renderEvents();
}

function heartbeatAge(node) {
  const age = Math.max(0, Math.round(Date.now() / 1000 - node.last_heartbeat));
  return `${age}s 前`;
}

function renderNodes() {
  const grid = $("#nodeGrid");
  const nodes = state.control?.nodes || [];
  if (!nodes.length) { grid.innerHTML = '<div class="empty-state">还没有节点。</div>'; return; }
  grid.innerHTML = nodes.map((node) => {
    const actions = [];
    if (node.status === "READY") {
      actions.push(`<button data-node="${node.node_id}" data-action="heartbeat">心跳</button>`);
      actions.push(`<button class="danger" data-node="${node.node_id}" data-action="fail">模拟故障</button>`);
    } else if (node.status === "QUARANTINED") {
      actions.push(`<button data-node="${node.node_id}" data-action="stop">确认旧实例停止</button>`);
    } else if (node.status === "OFFLINE") {
      actions.push(`<button class="primary" data-node="${node.node_id}" data-action="restart">重启节点</button>`);
    }
    return `<article class="node-card">
      <div class="node-head"><b>${escapeHtml(node.node_id)}</b><span class="status ${node.status}">${node.status}</span></div>
      <div class="node-meta">
        <span>generation <b>${node.generation}</b></span>
        <span>heartbeat <b>${heartbeatAge(node)}</b></span>
        <span>instance <b>${escapeHtml(node.instance_id)}</b></span>
        <span>GPU <b>${node.used_gpus}/${node.gpu_count}</b></span>
      </div>
      <div class="node-actions">${actions.join("")}</div>
    </article>`;
  }).join("");
}

$("#nodeGrid").addEventListener("click", async (event) => {
  const button = event.target.closest("button[data-action]");
  if (!button) return;
  const nodeId = button.dataset.node;
  const action = button.dataset.action;
  const node = state.control.nodes.find((item) => item.node_id === nodeId);
  if (!node) return;
  try {
    if (action === "heartbeat") {
      await api(`/api/control/nodes/${encodeURIComponent(nodeId)}/heartbeat`, {
        method: "POST", body: JSON.stringify({ instance_id: node.instance_id, generation: node.generation }),
      });
      toast(`${nodeId} 心跳已更新。`);
    } else if (action === "fail") {
      await api(`/api/control/nodes/${encodeURIComponent(nodeId)}/fail`, { method: "POST" });
      toast(`${nodeId} 已隔离，等待旧实例停止确认。`);
    } else if (action === "stop") {
      const result = await api(`/api/control/nodes/${encodeURIComponent(nodeId)}/stop-ack`, {
        method: "POST", body: JSON.stringify({ instance_id: node.instance_id, generation: node.generation }),
      });
      toast(`${nodeId} 旧实例已停止，${result.requeued_tasks} 个任务进入重排队。`);
    } else if (action === "restart") {
      const result = await api(`/api/control/nodes/${encodeURIComponent(nodeId)}/restart`, {
        method: "POST", body: JSON.stringify({}),
      });
      toast(`${nodeId} 已重启，新 generation ${result.node.generation}。`);
    }
    await loadControl();
  } catch (error) { toast(error.message, true); }
});

function renderControlTasks() {
  const body = $("#controlTaskRows");
  const tasks = state.control?.tasks || [];
  if (!tasks.length) {
    body.innerHTML = '<tr><td colspan="6" class="empty-state">还没有控制面任务。创建一个任务验证原子分配与故障恢复。</td></tr>';
    return;
  }
  body.innerHTML = tasks.map((task) => {
    const gpus = (task.gpus || []).map((lease) => `${lease.node_id}:${lease.gpu_index}`).join(", ") || "—";
    let actions = "";
    if (task.status === "QUEUED" || task.status === "REQUEUED") {
      actions = `<button class="primary" data-task="${escapeHtml(task.task_id)}" data-action="allocate">分配</button>`;
    } else if (task.status === "RUNNING") {
      actions = `<button data-task="${escapeHtml(task.task_id)}" data-action="complete">完成</button>
                 <button data-task="${escapeHtml(task.task_id)}" data-action="stale">旧回调</button>`;
    }
    return `<tr>
      <td>${escapeHtml(task.task_id)}<div class="muted">${escapeHtml(task.task_type)} · ${formatTime(task.gpu_count)} GPU</div></td>
      <td><span class="status-badge">${task.status}</span></td>
      <td>${escapeHtml(gpus)}</td>
      <td>${escapeHtml(task.node_id || "—")}</td>
      <td>v${task.execution_version}</td>
      <td>${actions}</td>
    </tr>`;
  }).join("");
}

$("#controlTaskRows").addEventListener("click", async (event) => {
  const button = event.target.closest("button[data-action]");
  if (!button) return;
  const taskId = button.dataset.task;
  const task = state.control.tasks.find((item) => item.task_id === taskId);
  if (!task) return;
  try {
    if (button.dataset.action === "allocate") {
      await api(`/api/control/tasks/${encodeURIComponent(taskId)}/allocate`, { method: "POST" });
      toast(`${taskId} 已分配。`);
    } else if (button.dataset.action === "complete") {
      await api(`/api/control/tasks/${encodeURIComponent(taskId)}/complete`, {
        method: "POST",
        body: JSON.stringify({ instance_id: task.instance_id, execution_version: task.execution_version }),
      });
      toast(`${taskId} 已完成，GPU 租约已释放。`);
    } else if (button.dataset.action === "stale") {
      try {
        await api(`/api/control/tasks/${encodeURIComponent(taskId)}/complete`, {
          method: "POST",
          body: JSON.stringify({ instance_id: `${task.instance_id}-old`, execution_version: task.execution_version }),
        });
        toast("意外接受了过期回调。", true);
      } catch (error) {
        toast(`已按预期拒绝过期回调：${error.message}`);
      }
    }
    await loadControl();
  } catch (error) { toast(error.message, true); }
});

$("#controlTaskForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  try {
    const task = await api("/api/control/tasks", {
      method: "POST",
      body: JSON.stringify({
        task_id: $("#ctId").value.trim() || null,
        gpu_count: numberOf($("#ctGpu").value, 1),
        duration: numberOf($("#ctDuration").value, 30),
        task_type: $("#ctType").value,
        allocate: $("#ctAllocate").checked,
      }),
    });
    $("#ctId").value = "";
    toast(task.allocated ? `任务 ${task.task.task_id} 创建并分配成功。` : `任务 ${task.task.task_id} 已进入队列。`);
    await loadControl();
  } catch (error) { toast(error.message, true); }
});

function renderEvents() {
  const events = state.control?.events || [];
  $("#eventLog").innerHTML = events.length ? events.map((event) => `
    <div class="event"><b>${escapeHtml(event.event_type)}</b>
      <span class="time">${new Date(Number(event.ts) * 1000).toLocaleTimeString()}</span>
      ${event.task_id ? `<br>task ${escapeHtml(event.task_id)}` : ""}
      ${event.node_id ? ` · ${escapeHtml(event.node_id)}` : ""}
      ${event.detail ? `<br>${escapeHtml(event.detail)}` : ""}
    </div>`).join("") : '<div class="empty-state">暂无事件。</div>';
}

$("#resetControl").addEventListener("click", async () => {
  try {
    await api("/api/control/reset", { method: "POST", body: JSON.stringify({ node_count: 3, gpus_per_node: 4 }) });
    await loadControl();
    toast("控制面已重置为 3 个节点、每节点 4 张 GPU。");
  } catch (error) { toast(error.message, true); }
});

$("#checkTimeouts").addEventListener("click", async () => {
  try {
    const result = await api("/api/control/check-timeouts", { method: "POST" });
    await loadControl();
    toast(result.quarantined.length ? `已隔离：${result.quarantined.join(", ")}` : "没有心跳超时的节点。");
  } catch (error) { toast(error.message, true); }
});

$("#refreshControl").addEventListener("click", () => loadControl().then(() => toast("节点状态已刷新。")).catch((error) => toast(error.message, true)));

$("#dispatchControl").addEventListener("click", async () => {
  try {
    const result = await api("/api/control/dispatch", { method: "POST" });
    await loadControl();
    toast(`调度完成：${result.allocated.length} 个任务获得 GPU。`);
  } catch (error) { toast(error.message, true); }
});

/* ---------- boot ---------- */
(async () => {
  renderSimTasks();
  try { await loadFiveTask(); } catch (error) { toast(error.message, true); }
  window.setInterval(() => {
    if (state.activeTab === "control") loadControl().catch(() => {});
  }, 5000);
})();
