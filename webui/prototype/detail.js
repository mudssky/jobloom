"use strict";

let panel = "", selectedDetail = "", pending = null, toastTimer, launchControl;
const dialog = $("overlay");

function toast(text, failed = false) {
  clearTimeout(toastTimer);
  const n = $("notice");
  const inside = dialog.open;
  if (inside) {
    const live = $("dialogNotice");
    if (live) {
      live.hidden = false;
      live.className = failed ? "inline-error" : "inline-ok";
      live.textContent = text;
      toastTimer = setTimeout(() => live.hidden = true,4000);
    }
    return;
  }
  n.innerHTML = `${icon(failed?"alert":"check",17)}<span>${esc(text)}</span>`;
  n.hidden = false;
  toastTimer = setTimeout(() => n.hidden = true, 3300);
}

function show(name, title, html, footer = "", layout = "modal") {
  $("tip").hidden = $("notice").hidden = true;
  if (!dialog.open) launchControl = document.activeElement?.dataset;
  panel = name;
  dialog.className = layout;
  dialog.innerHTML = `<div class="dialog-head"><h2 id="overlayTitle">${esc(title)}</h2>${mini("close","","关闭","x")}</div>
    <div class="dialog-body">${html}</div><div role="status" id="dialogNotice" hidden></div>
    ${footer?`<div class="dialog-foot">${footer}</div>`:""}`;
  if (!dialog.open) dialog.showModal();
  const target=dialog.querySelector("input[type=search], [autofocus]") || $("overlayTitle");
  target.tabIndex=target.id==="overlayTitle" ? -1 : 0;
  target.focus({preventScroll:true});
}

function closePanel() {
  panel = selectedDetail = "";
  pending = null;
  if (dialog.open) dialog.close();
  $("tip").hidden = true;
  if (launchControl?.act) {
    const el = [...document.querySelectorAll("button[data-act]")].find(b =>
      !dialog.contains(b) && b.dataset.act === launchControl.act && b.dataset.value === launchControl.value);
    el?.focus({preventScroll:true});
  }
  launchControl = null;
}

function facts(items) {
  return `<dl class="facts">${items.map(([label,value]) =>
    `<div><dt>${esc(label)}</dt><dd>${esc(value ?? "—")}</dd></div>`).join("")}</dl>`;
}

function detailHeader(s, row, name, status) {
  return `<div class="detail-header"><span class="svc-line">${dot(s.degraded?"warn":"good")}${s.name} · ${s.instance_id}</span>
    <div class="title-line"><h3>${esc(name)}</h3>${pill(status)}</div><code>${esc(row.id)}</code></div>`;
}

function deniedHint(s, replay = false) {
  const why = Demo.reason(s, ui.role, replay);
  if (!why) return "";
  const canChoose = isReader() || (replay && ui.role === "controller");
  return `<div class="access-note">${icon("shield",16)}<span>${why}</span>
    ${canChoose?link("roles","","切换角色"):link("service",s.id,"服务详情")}</div>`;
}

function showDetail(value) {
  const [kind,service,id] = value.split(":");
  const row = find(kind,`${service}:${id}`);
  if (!row || !services().some(s => s.id===service)) return;
  pending = null;
  selectedDetail = value;
  const s = svc(service);
  if (kind==="jobs") {
    const j = row, r = s.runs.find(r => r.id===j.run_id);
    const history = [...j.history].reverse();
    const dead = j.status==="dead";
    const active = !Demo.terminal.has(j.status);
    const reason = dead && r?.control_status==="cancelled" ? `<p class="inline-error">所属批次已取消，不能单独重放。请在批次中重跑失败项。</p>` : "";
    const historyHTML = !history.length ? `<p class="soft">尚未被 Worker 领取。</p>` :
      history.map(h => `<article class="history-item">
        <div class="history-title"><span>尝试 <code>${h.attempt_no}</code></span>${pill(h.status)}</div>
        <div class="history-time">${dateTime(h.started_at)} · ${h.finished_at ? duration(h.finished_at-h.started_at) : "进行中"}</div>
        <div class="history-info"><span>${h.phase}</span>${h.error_code?`<code class="negative">${h.error_code}</code>`:""}</div>
      </article>`).join("");
    show("detail","任务详情",`
      ${detailHeader(s,j,j.job_type,j.status)}
      ${facts([["队列",j.queue],["优先级",j.priority],["本轮尝试",`${j.attempts} / ${j.max_attempts}`],
        ["当前阶段",j.status==="running"?phase(j):"—"],["计划执行",dateTime(j.run_at)],["创建时间",dateTime(j.created_at)],
        ["结束时间",dateTime(j.finished_at)],["Fencing Token",j.fencing_token]])}
      ${r?`<button class="related" ${data("detail",detailKey("runs",r))}>${icon("layers")}<span>${esc(r.title)}</span><code>${r.id}</code>${icon("right")}</button>`:""}
      ${reason}${dead || active ? deniedHint(s,dead):""}
      <h4>尝试记录 <span>${j.history.length}</span></h4>
      <div class="history">${historyHTML}</div>
      <p class="soft">仅展示允许公开的阶段与错误码。输入、结果、租约身份和原始异常均不在此显示。</p>`,
      `${button("copy",j.id,"复制 ID","copy","ghost")}${dead?writeButton("jobs",j,"retry","primary"):active?writeButton("jobs",j,"cancel","danger-outline"):""}`,"drawer");
  } else if (kind==="runs") {
    const r = row, stats = Demo.summary(r), rate = speed(r);
    const parent = s.runs.find(x => x.id === r.parent_run_id);
    show("detail","批次详情",`${detailHeader(s,r,r.title,batchStatus(r))}
      <div class="detail-progress">${progress(r)}</div>
      <div class="mini-stats">${[["completed","完成"],["running","运行中"],["dead","失败"],["cancelled","取消"]].map(([k,l]) =>
        `<div><small>${l}</small><b class="${k==="dead" && stats.dead?"negative":""}">${stats[k]}</b></div>`).join("")}</div>
      ${facts([["生命周期",Demo.labels[stats.status]],["控制状态",r.control_status==="active"?"未暂停":Demo.labels[r.control_status]],["任务类型",r.task_type],["队列",r.queue],["运行并发",`${stats.running} / ${r.run_concurrency}`],["待执行 / 等待重试",`${stats.pending} / ${stats.retry_wait}`],
        ["平均吞吐",rate ? rate.toFixed(1)+" 项/分" : "—"],["预计剩余",eta(r)],
        ["开始时间",dateTime(r.started_at)],["结束时间",dateTime(r.finished_at)]])}
      <p class="soft">进度按已结束条目计算，包括失败和取消。吞吐是从批次开始至今或结束时的平均值。</p>
      ${parent?`<button class="related" ${data("detail",detailKey("runs",parent))}>${icon("layers")}<span>来源 · ${esc(parent.title)}</span>${icon("right")}</button>`:""}
      <div class="links-row">${link("members",keyOf(r),"查看全部 "+stats.total+" 项")}${stats.dead?link("failed",keyOf(r),"查看 "+stats.dead+" 个失败项"):""}</div>
      ${deniedHint(s,stats.finished)}
      <h4>重新执行</h4>
      <div class="actions">${stats.dead?writeButton("runs",r,"rerun-failed"):""}${writeButton("runs",r,"clone")}</div>
      <p class="soft">两种操作都会创建独立子批次，原批次与尝试记录保留。</p>`,
      stats.finished?button("close","","关闭"):writeButton("runs",r,"cancel","danger-outline")+writeButton("runs",r,r.control_status==="paused"?"resume":"pause","primary"),"drawer");
  } else {
    const t = row;
    const previous = t.history.find(h => h.finished_at);
    show("detail","调度与运行历史",`${detailHeader(s,t,t.name,scheduleStatus(t))}
      ${facts([["触发规则",recurrence(t)],["时区",t.timezone],["调度方式",t.mode==="leader"?"主节点 + CAS":"CAS"],["下次触发",t.paused?"已暂停":dateTime(t.next_run_at)],
        ["触发延迟",t.paused?"—":duration(lag(t))],["上次执行",dateTime(previous?.started_at)],["连续失败",t.consecutive_failures+" 次"]])}
      ${deniedHint(s)}
      <h4>最近执行 <span>${t.history.length}</span></h4>
      <div class="history">${t.history.map(h => `<article class="history-item">
        <div class="history-title"><span>${Demo.labels[h.trigger_source]}执行</span>${offline(s) && h.status==="running" ? '<span class="pill warn">结果待核实</span>':pill(h.status)}</div>
        <div class="history-time">${dateTime(h.started_at)} · ${h.finished_at?duration(h.finished_at-h.started_at):offline(s)?"恢复后核对":"执行中"}</div>
        <div class="history-info"><code>${h.id}</code><code>${h.instance_id}</code></div>
      </article>`).join("")}</div>`,
      writeButton("schedules",t,t.paused?"resume":"pause")+writeButton("schedules",t,"run","primary"),"drawer");
  }
}

function servicePanel(id) {
  const s = svc(id);
  const totals = Demo.counts(s.jobs);
  const countsLine = `${totals.pending} 待执行 · ${totals.running} 运行中 · ${totals.dead} 死信`;
  show("service","服务健康",`<div class="detail-header"><span class="svc-line">${dot(s.degraded?"warn":"good")}${serviceStatus(s)}</span>
    <h3>${s.name}</h3><p>${countsLine}</p></div>
    ${facts([["服务名",s.service_name],["实例 ID",s.instance_id],["存储后端",Demo.labels[s.backend_mode]],
      ["后端模式",s.backend_mode],["调度角色",Demo.labels[s.leadership]],["降级状态",s.degraded?"是":"否"],["协议版本","v1"],["快照时间",dateTime(asOf(s.id))],["上游权限",s.id==="index"?"只读":"读取、控制、重放"]])}
    ${s.id==="media"?`<h4>Redis 故障演练</h4>
      <p>${offline(s)?"连接已中断。仅允许明确可丢弃、未发送且无回执的新任务在本机执行。远端任务、批次和调度不会转移到内存。":
        s.degraded?"Redis 已恢复，新任务交给 Redis，远端调度和回收已开放。本地延迟、重试和运行中的任务留在本机排空，不会复制到 Redis。":
        "已恢复正常。进程外的业务副作用仍需幂等保护。"}</p>
      <p class="soft">故障阶段由演示场景指定，不根据健康字段推测网络状态。</p>
      ${button("recover",s.id,offline(s)?"模拟 Redis 恢复":s.degraded?"模拟排空完成":"模拟 Redis 断连","refresh")}`:""}
    <h4>本次查看范围</h4><p class="soft">切换范围会清除筛选和已选任务。不同服务出现相同 ID 时，操作只发送到所选服务。</p>`,
    button("close","","关闭")+button("scope",s.id,"进入"+s.name,"arrow","primary"),"drawer");
}

function rolesPanel() {
  show("roles","切换演示角色",`<p>原型只修改本页模拟数据。真实服务还会独立校验上游权限。</p>
    <div class="choice-list">${[
      ["reader","只读","查看状态、批次和执行历史"],
      ["controller","调度员","读取、立即运行、暂停、恢复和取消"],
      ["operator","运维员","全部演示权限，含重放死信和克隆批次"],
    ].map(([key,title,desc]) => `<button ${data("role",key)} aria-pressed="${ui.role===key}"><div><b>${title}</b><small>${desc}</small></div>${ui.role===key?icon("check",18):""}</button>`).join("")}</div>`);
}

function settingsPanel() {
  const media = svc("media");
  show("settings","演示设置",`<p class="soft">所有数据为本地合成，重新打开会恢复初始快照。</p>
    <label class="field">展示模式${select("modeSetting","展示模式",[["federated","多服务联邦"],["single","单服务内嵌"]],ui.mode)}</label>
    <label class="field" id="singleField" ${ui.mode!=="single"?"hidden":""}>内嵌服务${select("serviceSetting","内嵌服务",db.services.map(s=>[s.id,s.name]),activeService()?.id||"catalog")}</label>
    <label class="field">媒体处理 · Redis${select("recoverySetting","Redis 故障阶段",[["offline","断连，回退至本机内存"],["draining","已重连，本地任务排空中"],["normal","正常运行"]],media.recovery)}</label>
    <label class="field">快照场景${select("scene","快照场景",[["ready","正常快照"],["empty","空数据"],["error","读取失败"]],ui.error?"error":db.empty?"empty":"ready")}</label>
    <label class="check-field"><input type="checkbox" id="conflict" ${ui.conflict?"checked":""}>下次写操作模拟并发冲突</label>
    <p class="soft">切换模式会清空选择和筛选；切换空数据场景会重新生成模拟快照。</p>`,
    button("reset","","重置演示","retry","ghost")+button("applySettings","","应用设置","check","primary"));
}

function guidePanel() {
  show("guide","试用指南",`<p>这里不会连接外部服务。时间停留在示例快照，所有操作只作用于本页。</p>
    <h4>1 · 排查死信</h4><p>打开死信箱，进入一条任务查看尝试记录。切换到“运维员”，在内容采集中选择多条死信重放。已取消批次的任务会返回独立失败回执。</p>
    <h4>2 · 观察恢复</h4><p>在媒体处理的服务详情中模拟 Redis 恢复。调度可以先恢复，本地任务仍在原进程排空。</p>
    <h4>3 · 试用控制</h4><p>打开调度历史，立即运行一次；或进入批次，克隆全部条目、仅重跑失败项。写入前请核对服务和目标。</p>
    <h4>4 · 切换模式</h4><p>演示设置支持单服务、联邦、空数据、读取失败与并发冲突。搜索索引始终由上游限制为只读。</p>
    <p class="soft">Ctrl / ⌘ + K 全局搜索 · Esc 关闭浮层 · 所有时间为 UTC+8。</p>`,
    button("settings","","演示设置","sliders")+button("roles","","切换角色","shield","primary"));
}

function scopeMenu() {
  if (ui.mode==="single") return settingsPanel();
  show("scope","选择服务范围",`<div class="choice-list">${[["all","全部服务"],...db.services.map(s=>[s.id,s.name])].map(([id,name]) =>
    `<button ${data("scope",id)} aria-pressed="${ui.scope===id}"><b>${name}</b>${id===ui.scope?icon("check"):""}</button>`).join("")}</div>`);
}

function searchResults(term) {
  const groups = [["schedules","定时调度"],["runs","批次运行"],["jobs","任务队列"]];
  return groups.map(([kind,title]) => {
    const rows = all(kind).filter(x => matches(term,x.name,x.id,x.title,x.queue,x.job_type,x.run_id,svc(x.service).name)).slice(0,4);
    if (!rows.length) return "";
    return `<h4>${title}</h4>${rows.map(x => `<button class="search-row" ${data("detail",detailKey(kind,x))}>
      <span>${esc(x.name||x.title||x.job_type)}<small>${svc(x.service).name} · ${x.id}</small></span>${icon("right")}</button>`).join("")}`;
  }).join("") || empty("没有匹配的记录","请尝试任务 ID、服务名或队列名。");
}

function searchPanel() {
  if (ui.error) return toast("请先重新读取快照。",true);
  show("search",`搜索 · ${scopeName()}`,`<label class="local-search full">${icon("search")}<input type="search" id="globalTerm" placeholder="任务 ID、批次、队列或调度" aria-label="搜索当前范围"></label><div id="results">${searchResults("")}</div>`);
}
