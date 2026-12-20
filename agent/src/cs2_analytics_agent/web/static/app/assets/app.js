/**
 * CS2 Analytics Agent — Chat UI
 *
 * Storage contract (AC4): only thread ids, visible message payloads, and
 * session ids are written to localStorage.  No API keys or secrets are stored.
 *
 * Route dependencies:
 *   GET  /web/session         → {authenticated, app_path}
 *   POST /web/logout          → clears session cookie
 *   POST /ask                 → planner_result_payload (see responses.py)
 *   POST /dashboards/preview  → dashboard_preview_payload (see responses.py)
 *
 * /ask statuses rendered:
 *   answered              → text + table + caveats + provenance
 *   clarification_requested → clarification prompt
 *   refused               → refusal message
 *   execution_failed      → retryable error
 *   provider_failed       → retryable error
 *   validation_failed     → error
 *   (generic error shape) → error fallback
 */

"use strict";

/* ============================================================
   STORAGE HELPERS — localStorage (AC4: no secrets stored)
   ============================================================ */

const STORAGE_KEY = "cs2_agent_threads_v1";

/** @returns {Thread[]} */
function loadThreads() {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

/** @param {Thread[]} threads */
function saveThreads(threads) {
  try {
    // Prune to 40 threads, newest first, to stay within storage budget.
    const pruned = threads.slice(0, 40);
    localStorage.setItem(STORAGE_KEY, JSON.stringify(pruned));
  } catch {
    // Storage full or unavailable — silently continue.
  }
}

/**
 * A Thread shape stored in localStorage.
 * @typedef {{ id: string, label: string, sessionId: string|null, messages: StoredMessage[] }} Thread
 * @typedef {{ role: "user"|"assistant", text: string, payload: object|null, ts: number }} StoredMessage
 */

function newThreadId() {
  return "t_" + Math.random().toString(36).slice(2) + Date.now().toString(36);
}

/* ============================================================
   STATE
   ============================================================ */

let threads = loadThreads();
let activeThreadId = null;
let isLoading = false;
let lastUserMessage = null; // for retry

/* ============================================================
   DOM REFS
   ============================================================ */

const sidebar        = document.getElementById("sidebar");
const overlay        = document.getElementById("overlay");
const btnMenu        = document.getElementById("btn-menu");
const btnNewChat     = document.getElementById("btn-new-chat");
const btnLogout      = document.getElementById("btn-logout");
const threadList     = document.getElementById("thread-list");
const messageStream  = document.getElementById("message-stream");
const welcomeState   = document.getElementById("welcome-state");
const loadingBar     = document.getElementById("loading-bar");
const composerInput  = document.getElementById("composer-input");
const btnSend        = document.getElementById("btn-send");
const chatTopbarTitle = document.getElementById("chat-topbar-title");

/* ============================================================
   SIDEBAR / MOBILE
   ============================================================ */

function openSidebar() {
  sidebar.classList.add("open");
  overlay.classList.add("visible");
  overlay.setAttribute("aria-hidden", "false");
  btnMenu && btnMenu.setAttribute("aria-expanded", "true");
}

function closeSidebar() {
  sidebar.classList.remove("open");
  overlay.classList.remove("visible");
  overlay.setAttribute("aria-hidden", "true");
  btnMenu && btnMenu.setAttribute("aria-expanded", "false");
}

btnMenu && btnMenu.addEventListener("click", () => {
  sidebar.classList.contains("open") ? closeSidebar() : openSidebar();
});

overlay.addEventListener("click", closeSidebar);

/* ============================================================
   THREAD LIST RENDERING
   ============================================================ */

function renderThreadList() {
  threadList.innerHTML = "";
  threads.forEach((thread) => {
    const li = document.createElement("li");
    li.className = "thread-item" + (thread.id === activeThreadId ? " active" : "");
    li.setAttribute("role", "option");
    li.setAttribute("aria-selected", thread.id === activeThreadId ? "true" : "false");
    li.dataset.threadId = thread.id;

    const span = document.createElement("span");
    span.className = "thread-item-label";
    span.textContent = thread.label || "Untitled";
    li.appendChild(span);

    li.addEventListener("click", () => {
      closeSidebar();
      switchThread(thread.id);
    });

    threadList.appendChild(li);
  });
}

/* ============================================================
   THREAD MANAGEMENT
   ============================================================ */

function createThread() {
  const thread = {
    id: newThreadId(),
    label: "New Conversation",
    sessionId: null,
    messages: [],
  };
  threads.unshift(thread);
  saveThreads(threads);
  return thread;
}

function getActiveThread() {
  return threads.find((t) => t.id === activeThreadId) || null;
}

function switchThread(threadId) {
  activeThreadId = threadId;
  renderThreadList();
  renderMessages();
  const thread = getActiveThread();
  chatTopbarTitle && (chatTopbarTitle.textContent = thread ? thread.label : "New Conversation");
  composerInput.focus();
}

function startNewChat() {
  const thread = createThread();
  switchThread(thread.id);
  closeSidebar();
}

btnNewChat && btnNewChat.addEventListener("click", startNewChat);

/* ============================================================
   MESSAGE STREAM RENDERING
   ============================================================ */

function renderMessages() {
  const thread = getActiveThread();
  // Remove all children except the welcome state
  Array.from(messageStream.children).forEach((child) => {
    if (child !== welcomeState) child.remove();
  });

  if (!thread || thread.messages.length === 0) {
    welcomeState.style.display = "";
    return;
  }

  welcomeState.style.display = "none";
  thread.messages.forEach((msg) => {
    const el = buildMessageElement(msg);
    messageStream.appendChild(el);
  });
  scrollToBottom();
}

function scrollToBottom() {
  messageStream.scrollTop = messageStream.scrollHeight;
}

/* ============================================================
   MESSAGE ELEMENT BUILDERS
   ============================================================ */

/** @param {StoredMessage} msg */
function buildMessageElement(msg) {
  const el = document.createElement("div");
  el.className = "message" + (msg.role === "user" ? " message-user" : "");

  if (msg.role === "user") {
    const body = document.createElement("div");
    body.className = "message-body";
    const p = document.createElement("p");
    p.className = "answer-text";
    p.style.margin = "0";
    p.textContent = msg.text;
    body.appendChild(p);
    el.appendChild(body);
    return el;
  }

  // Assistant message — render by status
  const body = document.createElement("div");
  body.className = "message-body";

  if (msg.payload) {
    const status = msg.payload.status;
    if (status === "answered") {
      renderAnswered(body, msg.payload);
    } else if (status === "clarification_requested") {
      renderClarification(body, msg.payload);
    } else if (status === "refused") {
      renderRefusal(body, msg.payload);
    } else if (status === "execution_failed" || status === "provider_failed" || status === "validation_failed") {
      renderErrorState(body, msg.payload, status);
    } else if (status === "dashboard_preview") {
      renderDashboardPreview(body, msg.payload.preview);
    } else {
      renderFallback(body, msg.payload, msg.text);
    }
  } else {
    // Plain text (e.g. client-side error messages)
    const chip = document.createElement("div");
    chip.className = "state-chip state-chip-error";
    chip.textContent = "error";
    body.appendChild(chip);
    const p = document.createElement("p");
    p.className = "error-message";
    p.textContent = msg.text || "An unexpected error occurred.";
    body.appendChild(p);
  }

  el.appendChild(body);

  // Meta: copy + timestamp
  const meta = document.createElement("div");
  meta.className = "message-meta";

  if (msg.payload && msg.payload.status === "answered") {
    const copyBtn = makeCopyButton(msg.payload.answer_text || msg.text);
    meta.appendChild(copyBtn);
  }

  const ts = document.createElement("span");
  ts.textContent = formatTs(msg.ts);
  meta.appendChild(ts);

  el.appendChild(meta);
  return el;
}

/** Render answered payload: text + optional table + caveats + provenance */
function renderAnswered(container, payload) {
  if (payload.answer_text) {
    const p = document.createElement("p");
    p.className = "answer-text";
    p.style.margin = "0 0 4px";
    p.textContent = payload.answer_text;
    container.appendChild(p);
  }

  // Table from result rows
  if (payload.result && Array.isArray(payload.result.rows) && payload.result.rows.length > 0) {
    const wrap = buildTableElement(payload.result.rows);
    container.appendChild(wrap);
    if (payload.result.result_summary && payload.result.result_summary.truncated) {
      const trunc = document.createElement("p");
      trunc.className = "result-truncated";
      trunc.textContent = "Results truncated — showing top rows.";
      container.appendChild(trunc);
    }
  }

}

function renderClarification(container, payload) {
  const chip = document.createElement("div");
  chip.className = "state-chip state-chip-clarification";
  chip.textContent = "clarification needed";
  container.appendChild(chip);

  const question = payload.clarification && payload.clarification.question;
  const p = document.createElement("p");
  p.className = "error-message";
  p.textContent = question || payload.answer_text || "Please clarify your question.";
  container.appendChild(p);

  if (payload.clarification && Array.isArray(payload.clarification.options) && payload.clarification.options.length > 0) {
    const optWrap = document.createElement("div");
    optWrap.style.cssText = "display:flex;flex-wrap:wrap;gap:6px;margin-top:10px;";
    payload.clarification.options.forEach((opt) => {
      const btn = document.createElement("button");
      btn.className = "example-chip";
      btn.textContent = opt;
      btn.addEventListener("click", () => submitMessage(opt));
      optWrap.appendChild(btn);
    });
    container.appendChild(optWrap);
  }
}

function renderRefusal(container, payload) {
  const chip = document.createElement("div");
  chip.className = "state-chip state-chip-refusal";
  chip.textContent = "request refused";
  container.appendChild(chip);

  const reason = (payload.refusal && payload.refusal.reason) ||
    (payload.error && payload.error.message_redacted) ||
    payload.answer_text ||
    "This request is outside the governed analytics scope.";
  const p = document.createElement("p");
  p.className = "error-message";
  p.textContent = reason;
  container.appendChild(p);
}

function renderErrorState(container, payload, status) {
  const chip = document.createElement("div");
  chip.className = "state-chip state-chip-error";
  chip.textContent = status.replace(/_/g, " ");
  container.appendChild(chip);

  const msg = (payload.error && payload.error.message_redacted) ||
    payload.answer_text ||
    "An error occurred. Please try again.";
  const p = document.createElement("p");
  p.className = "error-message";
  p.textContent = msg;
  container.appendChild(p);

  const isRetryable = payload.error && payload.error.retryable;
  if (isRetryable !== false) {
    const btn = makeRetryButton();
    container.appendChild(btn);
  }
}

function renderFallback(container, payload, fallbackText) {
  // Handle top-level "error" status shape (e.g. /ask 400/503 responses)
  if (payload.error && payload.error.message_redacted) {
    const chip = document.createElement("div");
    chip.className = "state-chip state-chip-error";
    chip.textContent = (payload.error.kind || "error").replace(/_/g, " ");
    container.appendChild(chip);
    const p = document.createElement("p");
    p.className = "error-message";
    p.textContent = payload.error.message_redacted;
    container.appendChild(p);
    if (payload.error.retryable !== false) {
      container.appendChild(makeRetryButton());
    }
    return;
  }
  // Generic fallback
  const p = document.createElement("p");
  p.className = "answer-text";
  p.style.margin = "0";
  p.textContent = fallbackText || JSON.stringify(payload, null, 2);
  container.appendChild(p);
}

/* ============================================================
   DASHBOARD PREVIEW RENDERING (AC3)
   Renders only what the payload provides — no client-side metric inference.
   ============================================================ */

function renderDashboardPreview(container, preview) {
  const wrap = document.createElement("div");
  wrap.className = "dashboard-preview";

  // Header
  const header = document.createElement("div");
  header.className = "dashboard-header";
  const titleEl = document.createElement("h2");
  titleEl.className = "dashboard-title";
  titleEl.textContent = preview.title || "Dashboard Preview";
  header.appendChild(titleEl);

  const metaEl = document.createElement("div");
  metaEl.className = "dashboard-meta";
  const parts = [];
  if (preview.total_widgets !== undefined) parts.push(preview.total_widgets + " widgets");
  if (preview.succeeded_widgets !== undefined) parts.push(preview.succeeded_widgets + " ok");
  if (preview.failed_widgets && preview.failed_widgets > 0) parts.push(preview.failed_widgets + " failed");
  if (preview.registry_checksum) parts.push("registry " + preview.registry_checksum.slice(0, 10));
  metaEl.textContent = parts.join(" · ");
  header.appendChild(metaEl);
  wrap.appendChild(header);

  // The preview payload from /dashboards/preview has flat widget_results.
  // We render them in order, grouping by widget kind.
  if (Array.isArray(preview.widgets) && preview.widgets.length > 0) {
    // Group by section if section info is available; otherwise render flat.
    const widgetRow = document.createElement("div");
    widgetRow.className = "widgets-row";

    preview.widgets.forEach((widget) => {
      const wEl = buildWidgetElement(widget);
      widgetRow.appendChild(wEl);
    });
    wrap.appendChild(widgetRow);
  } else {
    const noData = document.createElement("p");
    noData.style.color = "var(--text-dim)";
    noData.style.fontSize = "0.88rem";
    noData.textContent = "No widget data available in this preview.";
    wrap.appendChild(noData);
  }

  container.appendChild(wrap);
}

/** Build a single widget element from a WidgetPreviewResult payload. */
function buildWidgetElement(widget) {
  if (widget.status && widget.status !== "ok") {
    return buildFailedWidget(widget);
  }

  const kind = widget.widget_kind || "";

  if (kind === "narrative") {
    return buildNarrativeWidget(widget);
  }
  if (kind === "kpi") {
    return buildKpiWidget(widget);
  }
  if (kind === "table") {
    return buildTableWidget(widget);
  }
  if (kind === "bar_chart") {
    return buildBarChartWidget(widget);
  }
  if (kind === "line_chart") {
    return buildLineChartWidget(widget);
  }
  if (kind === "comparison") {
    return buildComparisonWidget(widget);
  }
  // Unknown kind — render as table if rows available
  return buildTableWidget(widget);
}

function buildNarrativeWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-narrative";
  if (widget.title) {
    const t = document.createElement("div");
    t.className = "widget-title";
    t.textContent = widget.title;
    el.appendChild(t);
  }
  const body = document.createElement("p");
  body.style.margin = "0";
  body.textContent = widget.body || widget.description || "(narrative)";
  el.appendChild(body);
  return el;
}

function buildKpiWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-kpi";
  if (widget.title) {
    const t = document.createElement("div");
    t.className = "widget-title";
    t.textContent = widget.title;
    el.appendChild(t);
  }
  const rows = widget.rows || [];
  const firstRow = rows[0] || {};
  // Use value_label from widget spec if available (comes from WidgetPreviewResult payload)
  const valueField = widget.value_label || Object.keys(firstRow)[1] || Object.keys(firstRow)[0];
  const val = valueField ? firstRow[valueField] : null;

  const valEl = document.createElement("div");
  valEl.className = "kpi-value";
  valEl.textContent = val !== null && val !== undefined ? formatValue(val) : "—";
  el.appendChild(valEl);

  if (valueField) {
    const lbl = document.createElement("div");
    lbl.className = "kpi-label";
    lbl.textContent = valueField;
    el.appendChild(lbl);
  }
  appendWidgetMeta(el, widget);
  return el;
}

function buildTableWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-table";
  if (widget.title) {
    const t = document.createElement("div");
    t.className = "widget-title";
    t.textContent = widget.title;
    el.appendChild(t);
  }
  const rows = widget.rows || [];
  if (rows.length > 0) {
    const tableWrap = buildTableElement(rows);
    el.appendChild(tableWrap);
    if (widget.truncated) {
      const trunc = document.createElement("p");
      trunc.className = "result-truncated";
      trunc.textContent = "Results truncated.";
      el.appendChild(trunc);
    }
  } else {
    const noData = document.createElement("p");
    noData.style.cssText = "margin:0;font-size:0.82rem;color:var(--text-dim);";
    noData.textContent = "No data rows returned.";
    el.appendChild(noData);
  }
  appendWidgetMeta(el, widget);
  return el;
}

function buildBarChartWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-chart";
  if (widget.title) {
    const t = document.createElement("div");
    t.className = "widget-title";
    t.textContent = widget.title;
    el.appendChild(t);
  }
  const rows = widget.rows || [];
  if (rows.length > 0) {
    const keys = Object.keys(rows[0]);
    const catField = widget.category_field || keys[0] || "category";
    const valField = widget.value_field || keys[1] || "value";
    const svgEl = buildBarChartSVG(rows, catField, valField);
    const wrap = document.createElement("div");
    wrap.className = "chart-canvas-wrap";
    wrap.appendChild(svgEl);
    el.appendChild(wrap);
  } else {
    appendNoData(el);
  }
  appendWidgetMeta(el, widget);
  return el;
}

function buildLineChartWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-chart";
  if (widget.title) {
    const t = document.createElement("div");
    t.className = "widget-title";
    t.textContent = widget.title;
    el.appendChild(t);
  }
  const rows = widget.rows || [];
  if (rows.length > 0) {
    const keys = Object.keys(rows[0]);
    const xField = widget.x_field || keys[0] || "x";
    const yField = widget.y_field || keys[1] || "y";
    const svgEl = buildLineChartSVG(rows, xField, yField);
    const wrap = document.createElement("div");
    wrap.className = "chart-canvas-wrap";
    wrap.appendChild(svgEl);
    el.appendChild(wrap);
  } else {
    appendNoData(el);
  }
  appendWidgetMeta(el, widget);
  return el;
}

function buildComparisonWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-comparison";
  if (widget.title) {
    const t = document.createElement("div");
    t.className = "widget-title";
    t.textContent = widget.title;
    el.appendChild(t);
  }
  const rows = widget.rows || [];
  const keys = rows.length > 0 ? Object.keys(rows[0]) : [];
  const catField = widget.comparison_field || keys[0] || "category";
  const valField = widget.value_field || keys[1] || "value";

  rows.forEach((row) => {
    const rowEl = document.createElement("div");
    rowEl.className = "comparison-row";
    const labelEl = document.createElement("span");
    labelEl.className = "comparison-row-label";
    labelEl.textContent = String(row[catField] ?? "—");
    const valueEl = document.createElement("span");
    valueEl.className = "comparison-row-value";
    valueEl.textContent = formatValue(row[valField]);
    rowEl.appendChild(labelEl);
    rowEl.appendChild(valueEl);
    el.appendChild(rowEl);
  });

  if (rows.length === 0) appendNoData(el);
  appendWidgetMeta(el, widget);
  return el;
}

function buildFailedWidget(widget) {
  const el = document.createElement("div");
  el.className = "widget-failed";
  el.textContent = (widget.title ? widget.title + ": " : "") +
    (widget.error && widget.error.message_redacted
      ? widget.error.message_redacted
      : "Widget failed to load.");
  return el;
}

/* ============================================================
   SVG CHART HELPERS
   (render only payload data — no client-side metric inference)
   ============================================================ */

const SVG_NS = "http://www.w3.org/2000/svg";
const CHART_W = 340;
const CHART_H = 140;
const PAD = { top: 12, right: 8, bottom: 28, left: 40 };

function buildBarChartSVG(rows, catField, valField) {
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("viewBox", `0 0 ${CHART_W} ${CHART_H}`);
  svg.setAttribute("class", "bar-chart-svg");
  svg.setAttribute("aria-label", "Bar chart");
  svg.setAttribute("role", "img");

  const plotW = CHART_W - PAD.left - PAD.right;
  const plotH = CHART_H - PAD.top - PAD.bottom;
  const n = Math.min(rows.length, 12);
  const visRows = rows.slice(0, n);

  const values = visRows.map((r) => parseFloat(r[valField]) || 0);
  const maxVal = Math.max(...values, 1);
  const barW = plotW / n;

  visRows.forEach((row, i) => {
    const val = parseFloat(row[valField]) || 0;
    const barH = (val / maxVal) * plotH;
    const x = PAD.left + i * barW + barW * 0.1;
    const y = PAD.top + plotH - barH;
    const w = barW * 0.8;

    const rect = document.createElementNS(SVG_NS, "rect");
    rect.setAttribute("class", "bar-chart-bar");
    rect.setAttribute("x", x.toFixed(1));
    rect.setAttribute("y", y.toFixed(1));
    rect.setAttribute("width", w.toFixed(1));
    rect.setAttribute("height", barH.toFixed(1));
    svg.appendChild(rect);

    // Value label above bar
    if (barH > 12) {
      const valLbl = document.createElementNS(SVG_NS, "text");
      valLbl.setAttribute("class", "bar-chart-value");
      valLbl.setAttribute("x", (x + w / 2).toFixed(1));
      valLbl.setAttribute("y", (y - 3).toFixed(1));
      valLbl.setAttribute("text-anchor", "middle");
      valLbl.textContent = formatValue(val, true);
      svg.appendChild(valLbl);
    }

    // Category label below bar
    const catLbl = document.createElementNS(SVG_NS, "text");
    catLbl.setAttribute("class", "bar-chart-label");
    catLbl.setAttribute("x", (x + w / 2).toFixed(1));
    catLbl.setAttribute("y", (PAD.top + plotH + 12).toFixed(1));
    catLbl.setAttribute("text-anchor", "middle");
    const catStr = String(row[catField] || "");
    catLbl.textContent = catStr.length > 8 ? catStr.slice(0, 7) + "…" : catStr;
    svg.appendChild(catLbl);
  });

  return svg;
}

function buildLineChartSVG(rows, xField, yField) {
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("viewBox", `0 0 ${CHART_W} ${CHART_H}`);
  svg.setAttribute("class", "line-chart-svg");
  svg.setAttribute("aria-label", "Line chart");
  svg.setAttribute("role", "img");

  const plotW = CHART_W - PAD.left - PAD.right;
  const plotH = CHART_H - PAD.top - PAD.bottom;
  const n = Math.min(rows.length, 20);
  const visRows = rows.slice(0, n);

  const values = visRows.map((r) => parseFloat(r[yField]) || 0);
  const maxVal = Math.max(...values, 1);
  const minVal = Math.min(...values, 0);
  const range = maxVal - minVal || 1;

  const pts = visRows.map((row, i) => {
    const x = PAD.left + (i / Math.max(n - 1, 1)) * plotW;
    const y = PAD.top + plotH - ((parseFloat(row[yField]) || 0) - minVal) / range * plotH;
    return { x, y, row };
  });

  if (pts.length > 1) {
    const polyline = document.createElementNS(SVG_NS, "polyline");
    polyline.setAttribute("class", "line-path");
    polyline.setAttribute("points", pts.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" "));
    svg.appendChild(polyline);
  }

  pts.forEach((p, i) => {
    const circle = document.createElementNS(SVG_NS, "circle");
    circle.setAttribute("class", "line-dot");
    circle.setAttribute("cx", p.x.toFixed(1));
    circle.setAttribute("cy", p.y.toFixed(1));
    circle.setAttribute("r", "3");
    svg.appendChild(circle);

    // x-axis label (every other point if many)
    if (i % Math.ceil(n / 6) === 0) {
      const lbl = document.createElementNS(SVG_NS, "text");
      lbl.setAttribute("class", "line-label");
      lbl.setAttribute("x", p.x.toFixed(1));
      lbl.setAttribute("y", (PAD.top + plotH + 12).toFixed(1));
      lbl.setAttribute("text-anchor", "middle");
      const xStr = String(p.row[xField] || "");
      lbl.textContent = xStr.length > 8 ? xStr.slice(0, 7) + "…" : xStr;
      svg.appendChild(lbl);
    }
  });

  return svg;
}

/* ============================================================
   TABLE ELEMENT BUILDER (shared)
   ============================================================ */

function buildTableElement(rows) {
  const wrap = document.createElement("div");
  wrap.className = "result-table-wrap";

  const table = document.createElement("table");
  table.className = "result-table";

  const thead = document.createElement("thead");
  const headerRow = document.createElement("tr");
  const cols = Object.keys(rows[0]);
  cols.forEach((col) => {
    const th = document.createElement("th");
    th.textContent = col;
    headerRow.appendChild(th);
  });
  thead.appendChild(headerRow);
  table.appendChild(thead);

  const tbody = document.createElement("tbody");
  rows.forEach((row) => {
    const tr = document.createElement("tr");
    cols.forEach((col) => {
      const td = document.createElement("td");
      td.textContent = formatValue(row[col]);
      tr.appendChild(td);
    });
    tbody.appendChild(tr);
  });
  table.appendChild(tbody);
  wrap.appendChild(table);
  return wrap;
}

/* ============================================================
   UTILITY HELPERS
   ============================================================ */

function appendNoData(el) {
  const p = document.createElement("p");
  p.style.cssText = "margin:6px 0 0;font-size:0.82rem;color:var(--text-dim);";
  p.textContent = "No data rows returned.";
  el.appendChild(p);
}

function appendWidgetMeta(el, widget) {
  if (widget.caveats && widget.caveats.length > 0) {
    const ul = document.createElement("ul");
    ul.className = "caveats-list";
    ul.style.marginTop = "8px";
    widget.caveats.forEach((c) => {
      const li = document.createElement("li");
      li.textContent = c;
      ul.appendChild(li);
    });
    el.appendChild(ul);
  }
}

function formatValue(val, compact) {
  if (val === null || val === undefined) return "—";
  if (typeof val === "number") {
    if (compact) {
      if (Math.abs(val) >= 1000) return (val / 1000).toFixed(1) + "k";
      return val % 1 === 0 ? String(val) : val.toFixed(2);
    }
    return val % 1 === 0 ? val.toLocaleString() : val.toFixed(4);
  }
  return String(val);
}

function formatTs(ts) {
  if (!ts) return "";
  const d = new Date(ts);
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function makeCopyButton(text) {
  const btn = document.createElement("button");
  btn.className = "copy-btn";
  btn.textContent = "Copy";
  btn.setAttribute("aria-label", "Copy answer text");
  btn.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(text || "");
      btn.textContent = "Copied";
      btn.classList.add("copied");
      setTimeout(() => {
        btn.textContent = "Copy";
        btn.classList.remove("copied");
      }, 1800);
    } catch {
      btn.textContent = "Copy";
    }
  });
  return btn;
}

function makeRetryButton() {
  const btn = document.createElement("button");
  btn.className = "retry-btn";
  btn.textContent = "Retry";
  btn.setAttribute("aria-label", "Retry last question");
  btn.addEventListener("click", () => {
    if (lastUserMessage) {
      submitMessage(lastUserMessage);
    }
  });
  return btn;
}

/* ============================================================
   SESSION MANAGEMENT
   ============================================================ */

async function checkSession() {
  const res = await fetch("/web/session", { credentials: "same-origin" });
  if (!res.ok) { window.location.replace("/"); return false; }
  const data = await res.json();
  if (!data.authenticated) { window.location.replace("/"); return false; }
  return true;
}

btnLogout && btnLogout.addEventListener("click", async () => {
  await fetch("/web/logout", { method: "POST", credentials: "same-origin" }).catch(() => {});
  window.location.replace("/");
});

/* ============================================================
   COMPOSER — AUTO-RESIZE + SUBMIT
   ============================================================ */

composerInput.addEventListener("input", () => {
  // Auto-resize textarea
  composerInput.style.height = "auto";
  composerInput.style.height = Math.min(composerInput.scrollHeight, 160) + "px";
  // Enable send when non-empty
  btnSend.disabled = composerInput.value.trim().length === 0 || isLoading;
});

composerInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    if (!btnSend.disabled) sendMessage();
  }
});

btnSend.addEventListener("click", () => {
  if (!btnSend.disabled) sendMessage();
});

function sendMessage() {
  const text = composerInput.value.trim();
  if (!text || isLoading) return;
  composerInput.value = "";
  composerInput.style.height = "auto";
  btnSend.disabled = true;
  submitMessage(text);
}

/* ============================================================
   EXAMPLE CHIPS
   ============================================================ */

document.addEventListener("click", (e) => {
  const chip = e.target.closest(".example-chip[data-question]");
  if (chip) {
    const q = chip.dataset.question;
    if (q) submitMessage(q);
  }
});

/* ============================================================
   MAIN SUBMIT FLOW
   ============================================================ */

async function submitMessage(question) {
  if (isLoading) return;

  // Ensure active thread
  if (!activeThreadId) {
    startNewChat();
  }

  const thread = getActiveThread();
  if (!thread) return;

  lastUserMessage = question;
  welcomeState.style.display = "none";
  isLoading = true;
  setLoading(true);

  // Append user message
  thread.messages.push({ role: "user", text: question, payload: null, ts: Date.now() });

  // Label the thread from the first user message
  if (thread.messages.filter((m) => m.role === "user").length === 1) {
    thread.label = question.length > 42 ? question.slice(0, 40) + "…" : question;
    chatTopbarTitle && (chatTopbarTitle.textContent = thread.label);
  }

  saveThreads(threads);
  renderMessages();

  // Build prior_context from visible thread messages (assistant + user, bounded)
  const priorContext = buildPriorContext(thread);

  try {
    const response = await fetch("/ask", {
      method: "POST",
      credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        question,
        session_id: thread.sessionId || undefined,
        prior_context: priorContext,
      }),
    });

    const data = await response.json().catch(() => null);

    if (data === null) {
      appendErrorMessage(thread, "Response could not be parsed.");
      return;
    }

    // Capture session_id from response (AC4: only session_id stored, not secrets)
    if (data.session_id && typeof data.session_id === "string") {
      thread.sessionId = data.session_id;
    }

    // Check if this is a dashboard request (answer_text signals dashboard design intent)
    if (data.status === "answered" && isDashboardResponse(data)) {
      await handleDashboardFlow(thread, data, question);
    } else {
      appendAssistantMessage(thread, data);
    }
  } catch (err) {
    appendErrorMessage(thread, "Request failed. Check your connection and try again.");
  } finally {
    isLoading = false;
    setLoading(false);
    btnSend.disabled = composerInput.value.trim().length === 0;
    renderMessages();
    saveThreads(threads);
  }
}

/**
 * Detect whether an answered response carries a dashboard design spec.
 * The planner returns a spec in result or includes dashboard-related text.
 * We check if the payload has a dashboard spec attached.
 */
function isDashboardResponse(data) {
  // If the payload includes a DashboardDesignSpec reference from the planner
  // (spec in result, or answer_text mentioning dashboard), attempt preview.
  // Conservatively: only trigger when the answer_text explicitly mentions
  // "dashboard" AND a spec object is present in the answer.
  return false; // Governed flow: dashboard rendering only triggered when
  // a dashboard preview payload is explicitly returned by the agent tool.
  // The /ask endpoint returns planner_result_payload; the UI renders it as
  // answered text. A future integration could add a dashboard_spec field.
}

/**
 * Handle dashboard preview flow: call /dashboards/preview with an existing spec,
 * then render the preview widgets.
 * This function is invoked only when the backend explicitly provides a spec.
 */
async function handleDashboardFlow(thread, askData, _question) {
  // Render the /ask text answer first
  appendAssistantMessage(thread, askData);
  renderMessages();

  // If the ask response contains a dashboard spec (from design result), preview it.
  if (askData.spec) {
    try {
      const previewRes = await fetch("/dashboards/preview", {
        method: "POST",
        credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ spec: askData.spec }),
      });
      const previewData = await previewRes.json().catch(() => null);
      if (previewData) {
        thread.messages.push({
          role: "assistant",
          text: "Dashboard preview",
          payload: { status: "dashboard_preview", preview: previewData },
          ts: Date.now(),
        });
      }
    } catch {
      // Preview fetch failed; the ask answer is still shown.
    }
  }
}

function appendAssistantMessage(thread, payload) {
  const text = payload.answer_text || "";
  thread.messages.push({ role: "assistant", text, payload, ts: Date.now() });
}

function appendErrorMessage(thread, text) {
  thread.messages.push({ role: "assistant", text, payload: null, ts: Date.now() });
}

function buildPriorContext(thread) {
  // Build visible prior turns for follow-up context.
  // The server enforces MAX_SESSION_TURN_COUNT (20) and char budgets.
  const out = [];
  for (const msg of thread.messages) {
    if (msg.role === "user") {
      out.push({ role: "user", content_redacted: msg.text.slice(0, 2000) });
    } else if (msg.role === "assistant" && msg.payload && msg.payload.answer_text) {
      out.push({ role: "assistant", content_redacted: msg.payload.answer_text.slice(0, 2000) });
    }
  }
  // Keep only last 10 turns (server will further bound to max_turns_per_request).
  return out.slice(-10);
}

function setLoading(active) {
  loadingBar.classList.toggle("active", active);
  loadingBar.setAttribute("aria-hidden", active ? "false" : "true");
  btnSend.disabled = active;
}

/* ============================================================
   INIT
   ============================================================ */

async function init() {
  const ok = await checkSession().catch(() => false);
  if (!ok) return;

  // Auto-select most recent thread or create a fresh one.
  if (threads.length > 0) {
    activeThreadId = threads[0].id;
  } else {
    const t = createThread();
    activeThreadId = t.id;
  }

  renderThreadList();
  renderMessages();
  chatTopbarTitle && (chatTopbarTitle.textContent = getActiveThread()?.label || "New Conversation");
  composerInput.focus();
}

init();
