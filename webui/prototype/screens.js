"use strict";

const pageSize = 12;
const detailKey = (kind, row) => `${kind}:${keyOf(row)}`;
const rowLabel = (kind, row, label, sub, mono = false) => `<button class="identity" ${data("detail",detailKey(kind,row))}><span class="${mono?"mono":""}">${esc(label)}</span><small>${esc(sub)}</small></button>`;
const actionInfo = {
  pause:["暂停","pause"], resume:["恢复","play"], cancel:["取消","stop"],
  clone:["克隆","copy"], "rerun-failed":["重跑失败项","retry"], retry:["重试","retry"], run:["立即运行","play"],
};
const writeButton = (kind, row, action, cls = "") => {
  const [label, sym] = actionInfo[action];
  const s = svc(row.service);
  let disabled = Demo.reason(s, ui.role, ["retry","clone","rerun-failed"].includes(action));
  if (!disabled && kind === "jobs" && action === "retry" && s.runs.find(r => r.id===row.run_id)?.control_status === "cancelled")
    disabled = "所属批次已取消，不能单独重试";
  return button("change",`${detailKey(kind,row)}:${action}`,label,sym,cls,disabled);
};

function queueData() {
  const lanes = [];
  for (const queue of Object.keys(Demo.queues)) {
    for (const s of services()) {
      const jobs = s.jobs.filter(j => j.queue === queue);
      if (jobs.length) lanes.push({queue, service:s.id, jobs, ...Demo.counts(jobs)});
    }
  }
  return lanes;
}

// Each strand shows one queue. All rows share the same time and volume scales.
// The red cap is a count of terminal failures, not a second measure of retries.
function activity(lanes) {
  const span = Number(ui.period) * Demo.minute;
  const columns = 60;
  let max = 0;
  for (const lane of lanes) {
    lane.bins = Array.from({length:columns}, () => ({ok:0, bad:0}));
    for (const j of lane.jobs) {
      for (const h of j.history) {
        if (!["completed","failed"].includes(h.status) || h.finished_at <= db.now-span) continue;
        const index = Math.min(columns-1, Math.floor((h.finished_at-db.now+span)*columns/span));
        const bin = lane.bins[index];
        bin[h.status==="completed"?"ok":"bad"]++;
        max = Math.max(max, bin.ok+bin.bad);
      }
    }
  }
  const strand = lane => `<svg class="strand" viewBox="0 0 ${columns*6} 36" preserveAspectRatio="none" role="img" aria-label="${esc(lane.queue)}，近 ${ui.period} 分钟共完成 ${lane.bins.reduce((n,b) => n+b.ok,0)} 个任务">`+
    lane.bins.map((b,i) => {
      const h = b.ok ? Math.max(2,b.ok*33/max) : 0;
      const top = b.bad ? Math.max(4,b.bad*33/max) : 0;
      const from = db.now-span+i*span/columns;
      return `<rect x="${6*i}" y="${35-(h || 1)}" width="4.5" height="${h || 1}" rx="0.8" class="${h?"volume":"zero"}"/>
        ${top ? `<rect x="${6*i}" y="${Math.max(0,35-h-top)}" width="4.5" height="${top}" rx="0.8" class="break"/>` : ""}
        <rect class="hit" x="${6*i}" width="6" height="36" data-tip="${time(from,true)} – ${time(from+span/columns,true)} · 完成 ${b.ok} · 死信 ${b.bad}"/>`;
    }).join("") + "</svg>";
  const key = lane => `${lane.service}:${lane.queue}`;
  return `<section class="panel activity ${lanes.length===1?"solo-lane":lanes.length===2?"duo-lane":""}">
    <div class="panel-title"><h2>队列活动</h2>
      <div class="chart-options"><span class="legend"><i></i>完成<i></i>死信</span>
      ${select("period","活动时间范围",[["15","近 15 分钟"],["60","近 1 小时"],["120","近 2 小时"]],ui.period,"small")}</div>
    </div>
    ${!lanes.length ? empty("还没有任务","有任务入队后，这里会显示每条队列的活动。") : `
      <div class="lane lane-label"><span>队列 / 服务</span><span>每${ui.period==="15"?" 15 秒":ui.period==="60"?"分钟":" 2 分钟"}结束的任务</span><span>待执行</span><span>运行中</span><span>重试</span><span>死信</span></div>
      ${lanes.map(l => `<div class="lane" data-row="${key(l)}">
        <button class="identity" ${data("queue",key(l))}><span class="mono">${l.queue}</span><small>${svc(l.service).name}</small></button>
        <button ${data("queue",key(l))} class="chart-link" aria-label="查看 ${l.queue} 的任务">${strand(l)}</button>
        ${[["pending","待执行"],["running","运行"],["retry_wait","重试"],["dead","死信"]].map(([k,name]) => `<button ${data("queue",key(l)+":"+k)}
          aria-label="${l.queue} ${l[k]} 个${name}任务" class="lane-number ${l[k]===0?"muted":k==="dead"?"negative":""}"><span>${name}</span>${l[k]}</button>`).join("")}
      </div>`).join("")}
      <div class="lane lane-axis"><div></div><div><span>${time(db.now-span)}</span><span>${time(db.now-span/2)}</span><span>${time(db.now)}</span></div></div>
      ${lanes.length<=2 ? `<div class="lane-summary">${lanes.map(l=>`<button ${data("queue",key(l))}>
        <span><code>${l.queue}</code> · 近 ${ui.period} 分钟</span>
        <span>完成 <b>${fmt(l.bins.reduce((a,b)=>a+b.ok,0))}</b> · 死信 <b>${l.bins.reduce((a,b)=>a+b.bad,0)}</b> ${icon("right",14)}</span>
      </button>`).join("")}</div>`:""}`}
  </section>`;
}

function healthBlock() {
  const list = services();
  const s = list[0];
  return `<section class="panel health">
    <div class="panel-title"><h2>服务健康</h2><span class="meta">${list.filter(s => !s.degraded).length} / ${list.length} 正常</span></div>
    ${list.length>1 ? `<div class="health-list">${list.map(s => `<button class="health-row" ${data("service",s.id)}>
      <span class="health-head"><b>${s.name}</b><span class="status-text ${s.degraded?"warn":"good"}">${dot(s.degraded?"warn":"good")}${serviceStatus(s)}</span></span>
      <span class="service-meta"><code>${s.instance_id}</code><span>${Demo.labels[s.backend_mode]}</span><span>${Demo.labels[s.leadership]}</span></span>
    </button>`).join("")}</div>` : `<div class="focus-service">
      <div class="health-head"><strong>${s.name}</strong>${dot(s.degraded?"warn":"good")}${serviceStatus(s)}</div>
      ${facts([["服务名",s.service_name],["实例",s.instance_id],["存储后端",Demo.labels[s.backend_mode]],["调度角色",Demo.labels[s.leadership]],["运维权限",s.id==="index"?"上游只读":roles[ui.role]]])}
      ${link("service",s.id,"服务详情")}</div>`}
  </section>`;
}

function batchSpotlight() {
  const list = all("runs").filter(r => !Demo.summary(r).finished).sort(newest).slice(0,3);
  return `<section class="panel featured">${heading("活动批次","nav","runs")}
    ${!list.length ? empty("暂无活动批次","已结束的批次可在批次运行中查找。") : `
      <div class="spot-label"><span>批次 / 服务</span><span>处理进度</span><span>状态</span><span>预计剩余</span></div>
      ${list.map(r => `<div class="spot-row" data-open="${detailKey("runs",r)}">
        ${rowLabel("runs",r,r.title,svc(r.service).name+" · "+r.id)}${progress(r)}
        ${pill(batchStatus(r))}<span class="eta">${eta(r)}</span>
      </div>`).join("")}`}
  </section>`;
}

function upcoming() {
  const list = all("schedules").filter(s => !s.paused).sort((a,b) => a.next_run_at-b.next_run_at).slice(0,3);
  return `<section class="panel upcoming">${heading("近期调度","nav","schedules")}
    ${!list.length ? empty("暂无启用的调度") : list.map(s => `<button class="tick" ${data("detail",detailKey("schedules",s))}>
      <span class="tick-icon ${lag(s)>0?"warn":""}">${icon(lag(s)>0?"alert":"clock",17)}</span><span>${s.name}<small>${svc(s.service).name}</small></span>
      <span class="tick-at ${lag(s)>0?"warn":""}">${when(s)}</span>
    </button>`).join("")}
  </section>`;
}

function overview() {
  const stats = count(), lanes = queueData();
  const range = [["pending","待执行"],["running","运行中"],["retry_wait","等待重试"],["dead","死信"],["completed","已完成"]];
  const right = stats.dead ? `<button class="btn primary" ${data("nav","dlq")}>查看死信 ${icon("arrow",16)}</button>` : link("nav","jobs","查看任务");
  return `${titleRow(`${services().length} 个服务 · ${lanes.length} 条队列 · <span class="wide-stamp">${dateTime(db.now)}（UTC+8）</span><span class="short-stamp">模拟快照 ${time(db.now)}</span>`,right)}
    ${fallbackPanel()}
    <div class="metrics">${range.map(([k,name]) => `<button ${data("metric",k)}>
      <span>${dot(tone(k))}${name}</span><strong class="${k==="dead" && stats[k]?"negative":""}">${fmt(stats[k])}</strong>${icon("launch",14)}
    </button>`).join("")}</div>
    <div class="overview-grid">${activity(lanes)}${healthBlock()}${batchSpotlight()}${upcoming()}</div>`;
}

function matches(query,...fields) {
  const raw = fields.join(" ").toLowerCase();
  return query.toLowerCase().trim().split(/\s+/).every(k => raw.includes(k));
}

function filtered() {
  if (ui.view === "schedules") return all("schedules")
    .filter(s => (!ui.status || (ui.status==="failed" ? s.consecutive_failures>0 : ui.status==="paused" ? s.paused : !s.paused))
      && matches(ui.term,s.name,s.id,svc(s.service).name))
    .sort((a,b) => Number(a.paused)-Number(b.paused) || a.next_run_at-b.next_run_at);
  if (ui.view === "runs") return all("runs")
    .filter(r => (!ui.status || (ui.status==="paused" ? r.control_status==="paused" : Demo.summary(r).status===ui.status))
      && matches(ui.term,r.title,r.id,r.queue,r.task_type,svc(r.service).name)).sort(newest);
  return all("jobs").filter(j => (ui.view === "dlq" ? j.status==="dead" : !ui.status || j.status===ui.status)
    && (!ui.queue || ui.queue===`${j.service}:${j.queue}`) && (!ui.run || ui.run===keyed(j.service,j.run_id))
    && (!ui.type || ui.type===j.job_type) && matches(ui.term,j.id,j.job_type,j.queue,j.run_id,svc(j.service).name))
    .sort(ui.view === "dlq" ? (a,b) => b.finished_at-a.finished_at : newest);
}

function filters() {
  const jobs = ["jobs","dlq"].includes(ui.view);
  const statusKeys = ui.view==="schedules" ? ["active","paused","failed"] : ui.view==="runs" ?
    ["running","paused","pending","completed","partial_failed","failed","cancelled"] : Demo.states;
  const placeholder = jobs ? "搜索任务 ID、类型或批次" : ui.view==="runs" ? "搜索批次或任务类型" : "搜索调度名称或 ID";
  const hasFilters = ui.queue || ui.run || ui.status || ui.term || ui.type;
  const lanes = jobs ? queueData() : [];
  const types = [...new Set(all("jobs").map(j => j.job_type))];
  return `<div class="filters">
    <label class="local-search">${icon("search",16)}<input type="search" data-field="term" id="term" aria-label="${placeholder}" value="${esc(ui.term)}" placeholder="${placeholder}"></label>
    ${ui.view==="dlq"?"":select("status","筛选状态",[["","全部状态"],...statusKeys.map(v => [v,ui.view==="schedules" && v==="failed"?"连续失败":Demo.labels[v]])],ui.status)}
    ${jobs ? select("queue","筛选队列",[["","全部队列"],...lanes.map(l => [l.service+":"+l.queue,l.queue])],ui.queue) : ""}
    ${jobs ? select("run","筛选批次",[["","全部批次"],...all("runs").map(r => [keyOf(r),r.title+" · "+svc(r.service).name])],ui.run) : ""}
    ${jobs && ui.view!=="dlq" ? select("type","筛选任务类型",[["","全部类型"],...types.map(t => [t,t])],ui.type) : ""}
    <button class="link reset" ${data("clear")} ${hasFilters ? "" : "hidden"}>清除条件</button>
  </div>`;
}

function historyRow(s) {
  const last = s.history.find(h => h.status!=="running");
  return `<div class="data-row sched-row" data-open="${detailKey("schedules",s)}">
    ${rowLabel("schedules",s,s.name,svc(s.service).name+" · "+s.id)}
    <div class="cadence"><code>${recurrence(s)}</code><small>${s.timezone}</small></div>
    <div class="tick-time"><span class="mobile-label">上次 </span>${last?time(last.started_at,true):"—"}</div>
    <div class="tick-time ${lag(s)?"warn":""}"><span class="mobile-label">下次 </span>${s.paused?"—":time(s.next_run_at,true)}${lag(s)?`<small>${when(s)}</small>`:""}</div>
    <span class="failures ${s.consecutive_failures?"negative":""}"><span class="mobile-label">连续失败 </span>${s.consecutive_failures}</span>
    ${pill(scheduleStatus(s))}
    <div class="table-actions">${writeButton("schedules",s,"run","compact")}${mini("detail",detailKey("schedules",s),"查看运行历史","history")}</div>
  </div>`;
}

function batchRow(r) {
  const stats = Demo.summary(r), rate = speed(r);
  return `<div class="data-row batch-row" data-open="${detailKey("runs",r)}">
    ${rowLabel("runs",r,r.title,svc(r.service).name+" · "+r.id)}
    ${progress(r)}
    <span class="failures ${stats.dead?"negative":""}"><span class="mobile-label">失败 </span>${stats.dead}</span>
    <div class="rate"><span class="mobile-label">吞吐 </span>${rate?rate.toFixed(1)+" 项/分":"—"}</div>
    <div class="eta"><span class="mobile-label">剩余 </span>${eta(r)}</div>
    ${pill(batchStatus(r))}
    <div class="table-actions">${stats.finished ? writeButton("runs",r,stats.dead?"rerun-failed":"clone","compact") : writeButton("runs",r,r.control_status==="paused"?"resume":"pause","compact")}
      ${mini("detail",detailKey("runs",r),"批次详情","right")}</div>
  </div>`;
}

function jobRow(j) {
  const dead = ui.view==="dlq", selected = ui.selected.has(keyOf(j));
  const foreign = ui.selected.size && !ui.selected.values().next().value.startsWith(j.service+":");
  const last = j.history.at(-1);
  const issued = !Demo.terminal.has(j.status);
  return `<div class="data-row job-row ${dead?"with-box":""} ${selected?"selected":""}" data-open="${detailKey("jobs",j)}">
    ${dead?`<label class="pick"><input type="checkbox" aria-label="选择 ${svc(j.service).name} ${j.id}" data-pick="${keyOf(j)}" ${selected?"checked":""} ${foreign?'disabled title="不能跨服务重放"':""}></label>`:""}
    ${rowLabel("jobs",j,j.job_type,svc(j.service).name+" · "+j.id,true)}
    <div class="queue-cell"><code>${j.queue}</code><small>${j.run_id || "独立任务"}</small></div>
    <code class="task-phase">${esc(dead ? last?.error_code : phase(j))}</code>
    <span class="tries">${j.attempts} / ${j.max_attempts}<small class="mobile-label"> 次尝试</small></span>
    <div class="time-col">${time(dead?j.finished_at:j.created_at,true)}</div>
    ${pill(j.status)}
    <div class="table-actions">${j.status==="dead"?writeButton("jobs",j,"retry","compact"):issued?writeButton("jobs",j,"cancel","compact"):""}
      ${mini("detail",detailKey("jobs",j),"任务详情","right")}</div>
  </div>`;
}

function inventory() {
  const rows = filtered();
  const dlq = ui.view === "dlq";
  const cfg = {
    schedules: ["sched-row",["调度 / 服务","频率 / 时区","上次执行","下次执行","连续失败","状态","操作"],historyRow],
    runs: ["batch-row",["批次 / 服务","处理进度","失败","平均吞吐","预计剩余","状态","操作"],batchRow],
    jobs: ["job-row",["任务类型 / ID","队列 / 批次","阶段 / 错误","尝试","创建时间","状态","操作"],jobRow],
    dlq: ["job-row with-box",["","任务类型 / ID","队列 / 批次","错误码","尝试","结束时间","状态","操作"],jobRow],
  }[ui.view];
  const numPages = Math.max(1,Math.ceil(rows.length/pageSize));
  ui.page = Math.min(ui.page,numPages-1);
  const visible = rows.slice(ui.page*pageSize,(ui.page+1)*pageSize);
  const group = ui.selected.size ? svc(ui.selected.values().next().value.split(":")[0]) : activeService();
  const scope = group ? `${group.name} · ` : "";
  const selectable = group ? rows.filter(j => j.service===group.id).length : 0;
  const allPicked = selectable>0 && ui.selected.size===Math.min(selectable,100);
  const cannot = !ui.selected.size ? "请先选择同一服务下的任务" : Demo.reason(group,ui.role,true);
  const selection = dlq ? `<div class="selection ${ui.selected.size||group?"picked":""}">
    <span>${scope}已选 ${ui.selected.size} 项</span>
    ${group && selectable && !allPicked ? button("pickGroup",group.id,"全选该服务","","ghost") : ""}
    ${ui.selected.size ? button("clearPicks","","取消选择","","ghost") : ""}
    ${button("bulk","",`重放所选${ui.selected.size?` (${ui.selected.size})`:""}`,"retry","primary",cannot)}
  </div>` : "";
  const noResults = rows.length === 0 && (ui.term||ui.status||ui.queue||ui.run||ui.type);
  return `<div class="table-meta"><span>共 ${fmt(rows.length)} 项</span>${selection}</div>
    ${visible.length ? `<section class="listing">
      <div class="data-row head-row ${cfg[0]}">${cfg[1].map(t => `<span>${t}</span>`).join("")}</div>
      ${visible.map(cfg[2]).join("")}
      </section>
      ${numPages===1?"":`<div class="pager">${button("page","-1","上一页","left","",ui.page===0?"已是第一页":"")}<span>${ui.page+1} / ${numPages}</span>
        ${button("page","1","下一页","","",ui.page===numPages-1?"已是最后一页":"")}</div>`}` :
      empty(noResults?"没有匹配项":dlq?"没有待处理的死信":"这里暂时没有记录",noResults?"试试更换条件或服务范围。":"当前服务范围暂无可显示的数据。",
        noResults ? button("clear","","清除筛选") : "")}`;
}

function lists() {
  const description = {
    schedules: "查看自动触发时间与历史记录，手动执行不会改变排期。",
    runs: "跟踪批次进度、失败项与处理速度。",
    jobs: "按任务类型、状态、队列或所属批次查找执行记录。",
    dlq: "在同一个服务内选择任务。重放只会重新入队，不代表执行成功。",
  };
  const s = activeService();
  const access = s && (offline(s) || s.id==="index")
    ? button("service",s.id,offline(s)?"查看降级":"上游只读","info","access-btn")
    : button("roles","",isReader()?"切换角色":roles[ui.role]+"权限",isReader()?"eye":"shield","access-btn");
  return `${titleRow(description[ui.view],access)}
    ${fallbackPanel()}${filters()}<div id="inventory">${inventory()}</div>`;
}
