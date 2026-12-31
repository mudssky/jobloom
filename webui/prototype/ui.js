"use strict";

const $ = id => document.getElementById(id);
const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({
  "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;",
})[c]);
const fmt = n => n.toLocaleString("en-US");
const time = (ms, seconds = false) => ms ? new Date(ms + 8 * 3600000).toISOString().slice(11, seconds ? 19 : 16) : "—";
const dateTime = ms => ms ? new Date(ms + 8 * 3600000).toISOString().slice(5, 10).replace("-", "/") + " " + time(ms, true) : "—";
const duration = ms => {
  if (ms == null) return "—";
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return s + " 秒";
  if (s < 3600) return Math.floor(s / 60) + " 分 " + String(s % 60).padStart(2, "0") + " 秒";
  return Math.floor(s / 3600) + " 小时 " + Math.floor(s % 3600 / 60) + " 分";
};
const pages = {
  overview: ["运行概览","grid"], schedules:["定时调度","clock"], runs:["批次运行","layers"],
  jobs:["任务队列","list"], dlq:["死信箱","inbox"],
};
const roles = {reader:"只读", controller:"调度员", operator:"运维员"};
const icons = {
  grid:'<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
  layers:'<path d="m12 3 10 5-10 5L2 8zM2 12l10 5 10-5M2 16l10 5 10-5"/>',
  clock:'<circle cx="12" cy="12" r="9"/><path d="M12 6.5V12l4 2"/>',
  list:'<path d="M9 5h12M9 12h12M9 19h12M3 5h1M3 12h1M3 19h1"/>',
  inbox:'<path d="M3 14 6.5 4h11L21 14v5a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1zM3 14h5l2 3h4l2-3h5M12 7v2m0 2v.2"/>',
  search:'<circle cx="10.5" cy="10.5" r="7"/><path d="m16 16 5 5"/>',
  network:'<rect x="9" y="3" width="6" height="5" rx="1"/><rect x="2" y="16" width="6" height="5" rx="1"/><rect x="16" y="16" width="6" height="5" rx="1"/><path d="M12 8v4m-7 4v-4h14v4"/>',
  server:'<rect x="3" y="3" width="18" height="7.5" rx="1.7"/><rect x="3" y="13.5" width="18" height="7.5" rx="1.7"/><path d="M7 6.7h.1M7 17.2h.1"/>',
  db:'<ellipse cx="12" cy="5.5" rx="8" ry="3.3"/><path d="M4 5.5v13a8 3.3 0 0 0 16 0v-13M4 12a8 3.3 0 0 0 16 0"/>',
  shield:'<path d="m12 2 8 3v6c0 5-4 9-8 11-4-2-8-6-8-11V5zM9 12l2 2 4-4"/>',
  chevron:'<path d="m6 9 6 6 6-6"/>', right:'<path d="m9 6 6 6-6 6"/>', left:'<path d="m15 6-6 6 6 6"/>',
  arrow:'<path d="M4 12h16m-6-6 6 6-6 6"/>', launch:'<path d="M6 18 18 6H8m10 0v10"/>',
  refresh:'<path d="M20 4v6h-6m6 0a8 8 0 1 0-.6 6"/>',
  menu:'<path d="M3 6h18M3 12h18M3 18h18"/>',
  alert:'<path d="M10.5 4a1.8 1.8 0 0 1 3 0l8 14a1.7 1.7 0 0 1-1.5 2.5H4A1.7 1.7 0 0 1 2.5 18zM12 9v4m0 3v.2"/>',
  info:'<circle cx="12" cy="12" r="9"/><path d="M12 11v5m0-9v.3"/>',
  check:'<path d="M4 12.5 9 18 20 6"/>', x:'<path d="m6 6 12 12M18 6 6 18"/>',
  sliders:'<path d="M3 7h3m5 0h10M3 17h10m5 0h3"/><circle cx="8.5" cy="7" r="2.5"/><circle cx="15.5" cy="17" r="2.5"/>',
  eye:'<path d="M2 12s3.4-7 10-7 10 7 10 7-3.4 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/>',
  play:'<path d="M6 4.5v15l13-7.5z"/>', pause:'<path d="M8 5v14m8-14v14"/>',
  copy:'<rect x="8" y="8" width="12" height="13" rx="2"/><path d="M15 8V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v8a2 2 0 0 0 2 2h3"/>',
  retry:'<path d="M3 5v6h6M3 11a9 9 0 1 1 1 6"/>',
  history:'<path d="M3 4v6h6M3 10a9 9 0 1 1 1 6M12 7v5l3 2"/>',
  stop:'<circle cx="12" cy="12" r="9"/><path d="m6 6 12 12"/>',
  file:'<path d="M14 2H5v20h14V7zM14 2v5h5M8 12h8m-8 4h5"/>',
  bolt:'<path d="m14 2-11 12h8l-1 8 11-13h-8z"/>',
};
const icon = (name, size = 17) => `<svg class="icon" width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${icons[name] || ""}</svg>`;
const dot = tone => `<i class="dot ${tone}" aria-hidden="true"></i>`;
const tone = key => ({running:"action", pending:"neutral", retry_wait:"warn", dead:"bad", completed:"good",
  failed:"bad", partial_failed:"warn", uncertain:"warn", retry:"warn", lost:"bad", active:"good", paused:"neutral"}[key] || "neutral");
const pill = key => `<span class="pill ${tone(key)}">${dot(tone(key))}${Demo.labels[key]}</span>`;
const data = (act, value = "") => `data-act="${act}" data-value="${esc(value)}"`;
const button = (act, value, text, symbol, cls = "", disabled = "") =>
  `<button ${data(act, value)} class="btn ${cls}" ${disabled ? `disabled title="${esc(disabled)}"` : ""}>${symbol ? icon(symbol, 16) : ""}${esc(text)}</button>`;
const mini = (act, value, label, sym, cls = "") =>
  `<button class="icon-btn ${cls}" ${data(act, value)} aria-label="${esc(label)}" title="${esc(label)}">${icon(sym, 18)}</button>`;
const link = (act, value, text) => `<button class="link" ${data(act,value)}>${esc(text)}${icon("right",14)}</button>`;
const opt = (value, label, selected) => `<option value="${esc(value)}" ${value === selected ? "selected" : ""}>${esc(label)}</option>`;
const select = (name, label, choices, value, cls = "") => `<label class="select ${cls}"><select aria-label="${esc(label)}" data-field="${name}">${choices.map(([k,v]) => opt(k,v,value)).join("")}</select>${icon("chevron",14)}</label>`;
const initial = () => ({
  view: "overview", mode: "federated", scope: "all", role: "reader", period: "60",
  status: "", queue: "", type: "", run: "", term: "", page: 0, selected: new Set(), conflict: false, error: false,
});
let db = Demo.create(), ui = initial();
const svc = id => db.services.find(s => s.id === id);
const services = () => ui.scope === "all" ? db.services : [svc(ui.scope)];
const all = kind => services().flatMap(s => s[kind]);
const count = () => Demo.counts(all("jobs"));
const keyed = (service,id) => `${service}:${encodeURIComponent(id)}`;
const keyOf = row => keyed(row.service,row.id);
const find = (kind, key) => {
  const [id, local] = key.split(":");
  return svc(id)?.[kind]?.find(x => x.id === decodeURIComponent(local));
};
const newest = (a,b) => b.created_at - a.created_at || b.id.localeCompare(a.id);
const isReader = () => ui.role === "reader";
const scopeName = () => ui.scope === "all" ? "全部服务" : svc(ui.scope).name;
const activeService = () => ui.scope !== "all" && svc(ui.scope);
const heading = (title, act, value, text = "查看全部") =>
  `<div class="panel-title"><h2>${title}</h2>${act ? link(act, value, text) : ""}</div>`;
const empty = (title, body = "", footer = "") => `<div class="empty">${icon("inbox",25)}<strong>${title}</strong>${body ? `<span>${body}</span>` : ""}${footer}</div>`;
const phase = j => j.status === "running" ? j.history.at(-1)?.phase :
  ["retry_wait","dead"].includes(j.status) ? j.history.at(-1)?.error_code || "—" : "—";
const batchStatus = r => {
  const st = Demo.summary(r);
  return !st.finished && r.control_status==="paused" ? "paused" : st.status;
};
const asOf = id => svc(id).recovery==="offline" ? svc(id).snapshot : db.now;
const recurrence = s => s.cron_expr || `每 ${s.interval_seconds / 60} 分钟`;
const scheduleStatus = s => s.history[0]?.status === "running" ? (offline(svc(s.service))?"uncertain":"running") : s.paused ? "paused" : "active";
const serviceStatus = s => s.recovery === "offline" ? "本地回退" : s.recovery === "draining" ? "排空中" : "正常";
const offline = s => s.recovery === "offline";
const lag = s => !s.paused && s.enabled ? Math.max(asOf(s.service) - s.next_run_at,0) : 0;
const when = s => s.paused ? "已暂停" : lag(s) > 0 ? `延迟 ${Math.floor(lag(s)/Demo.minute)} 分` : time(s.next_run_at);
const percent = summary => summary.finished ? 100 : Math.min(99,Math.round(summary.done / summary.total * 100));
const speed = r => {
  const stats = Demo.summary(r);
  const elapsed = (r.finished_at || asOf(r.service)) - r.started_at;
  return r.started_at && stats.done && elapsed > 0 ? stats.done * Demo.minute / elapsed : null;
};
const eta = r => {
  const st = Demo.summary(r), rate = speed(r);
  if (st.status !== "running" || r.control_status === "paused" || !rate) return "—";
  return `约 ${Math.max(1,Math.ceil((st.total-st.done)/rate))} 分`;
};
const progress = r => {
  const st = Demo.summary(r);
  return `<div class="progress">
    <div class="bar" aria-hidden="true"><i style="width:${st.completed / st.total * 100}%"></i><i class="part-bad" style="width:${st.dead / st.total * 100}%"></i><i class="part-cancel" style="width:${st.cancelled / st.total * 100}%"></i></div>
    <div class="progress-label"><span>${fmt(st.done)} / ${fmt(st.total)}</span><strong>${percent(st)}%</strong></div>
  </div>`;
};

function navigation() {
  const dead = count().dead;
  const mode = ui.mode === "single" ? "单服务内嵌" : "多服务联邦";
  return `<div class="nav-content">
    <button class="mode-button" ${data("settings")}>
      ${icon(ui.mode === "single" ? "server" : "network",18)}<span>${mode}</span>${icon("chevron",14)}
    </button>
    <nav>${Object.entries(pages).map(([id,[label, sym]]) =>
      `<button class="nav-item" ${data("nav",id)} ${ui.view === id ? 'aria-current="page"' : ""}>
        ${icon(sym,18)}<span>${label}</span>${id === "dlq" && dead > 0 && !ui.error ? `<b class="dead-count">${dead}</b>` : ""}
      </button>`).join("")}</nav>
    <div class="rule"></div>
    <div class="nav-title">${ui.mode === "single" ? "当前服务" : "服务范围"}</div>
    ${ui.mode === "single" ? "" : `<button class="nav-item svc-nav" ${data("scope","all")} aria-pressed="${ui.scope==="all"}">${icon("layers",17)}<span>全部服务</span><span class="scope-count">${db.services.length}</span></button>`}
    ${(ui.mode === "single" ? services() : db.services).map(s => `<button class="nav-item svc-nav" ${data(ui.mode==="single"?"service":"scope",s.id)} aria-pressed="${ui.scope===s.id}">
        ${dot(s.degraded ? "warn" : "good")}<span>${s.name}</span>${s.degraded ? '<span class="hint-warn">降级</span>' : ""}
    </button>`).join("")}
    <div class="rail-foot">
      <button class="nav-item" ${data("settings")}>${icon("sliders",18)}<span>演示设置</span></button>
      <button class="nav-item" ${data("guide")}>${icon("info",18)}<span>使用指南</span></button>
      <div class="offline-label">${dot("neutral")}离线原型 · 模拟数据</div>
    </div>
  </div>`;
}

function chrome() {
  $("rail").innerHTML = navigation();
  $("top").innerHTML = `
    ${mini("menu","","打开导航","menu","mobile-menu")}
    <span class="crumb"><span>${ui.mode==="single" ? "内嵌" : "联邦"}</span>${icon("right",14)}<button ${data("scopeMenu")}>${scopeName()}${icon("chevron",13)}</button></span>
    <button class="global-search" ${data("search")} aria-label="搜索任务、批次或调度">${icon("search",17)}<span>搜索任务、批次或调度</span><kbd>Ctrl K</kbd></button>
    <div class="top-right">
      <button class="sync" ${data("refresh")} title="重新读取模拟快照" aria-label="刷新模拟数据">${icon("refresh",15)}<span>${time(db.now,true)}</span></button>
      <button class="role" ${data("roles")} aria-label="切换演示角色，当前${roles[ui.role]}">${icon(isReader()?"eye":"shield",16)}${roles[ui.role]}${icon("chevron",13)}</button>
    </div>`;
  document.title = pages[ui.view][0] + " · " + scopeName() + " · JobLoom";
}

function titleRow(subtitle, right = "") {
  return `<div class="page-head"><div><h1>${pages[ui.view][0]}</h1><div class="subtitle">${subtitle}</div></div>${right}</div>`;
}

function fallbackPanel() {
  const media = services().find(s => s.degraded);
  if (!media) return "";
  return `<div class="warning">${icon("alert",17)}
    <span><b>${media.name}已降级</b> · ${offline(media) ? "Redis 断连，仅接收可丢弃的新任务。批次与调度显示上次快照。" : "Redis 已恢复，远端调度可用；本地任务正在排空。"}</span>
    ${link("service", media.id,"查看详情")}</div>`;
}
