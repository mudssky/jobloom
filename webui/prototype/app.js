"use strict";

let refreshing = false;
const explanations = {
  forbidden:"当前角色或上游没有授予这项权限。",
  invalid_state_transition:"状态已改变，或所属批次已取消。请核对后再操作。",
  schedule_already_running:"调度正在执行，请在历史中查看进度，勿重复触发。",
  fencing_mismatch:"任务所有权已变化，本次操作未生效。请刷新记录。",
  not_found:"目标已不存在，请刷新当前服务。",
  invalid_argument:"所选内容无效，请检查目标。",
};

function render(resetScroll = false) {
  chrome();
  $("main").innerHTML = ui.error ? `${titleRow("上次读取未成功。")}
    <div class="error-scene">${empty("暂时无法读取数据","当前显示的是连接失败演练，未把未知数据当作零。",button("refresh","","重新加载","refresh","primary"))}</div>` :
    ui.view==="overview" ? overview() : lists();
  if (resetScroll) $("main").scrollTop = 0;
}

function clearFilters() {
  Object.assign(ui, {page:0,queue:"",run:"",term:"",type:"",status:""});
  ui.selected.clear();
}

function navigate(view, filters={}) {
  closePanel();
  clearFilters();
  ui.view = view;
  Object.assign(ui, filters);
  render(true);
}

function recover(stage) {
  const s = svc("media");
  if (stage==="offline" && !offline(s)) s.snapshot=db.now;
  s.recovery = stage;
  s.degraded = stage!=="normal";
  s.backend_mode = s.degraded ? "redis_memory_fallback" : "redis";
  s.leadership = stage==="offline" ? "unavailable" : "single";
  Demo.reconcile(db,s);
}

function applySettings() {
  const get = key => dialog.querySelector(`[data-field="${key}"]`).value;
  const mode = get("modeSetting"), scene = get("scene");
  const scope = mode==="single" ? get("serviceSetting") : ui.mode==="single" ? "all" : ui.scope;
  if (db.empty !== (scene==="empty")) db = Demo.create(scene==="empty");
  ui.mode = mode; ui.scope = scope;
  ui.error = scene==="error"; ui.conflict = $("conflict").checked;
  recover(get("recoverySetting"));
  navigate("overview");
  toast("已应用演示设置。");
}

function checkSelection(key, checked) {
  if (checked) {
    const first = ui.selected.values().next().value;
    if (first && first.split(":")[0]!==key.split(":")[0]) return toast("请在同一个服务内选择。", true);
    if (ui.selected.size>=100) return toast("每次最多选择 100 条。",true);
    ui.selected.add(key);
  } else ui.selected.delete(key);
  $("inventory").innerHTML = inventory();
  document.querySelector(`[data-pick="${key}"]`)?.focus({preventScroll:true});
}

function askChange(value, bulk=false) {
  let cmd;
  if (bulk) {
    if (!ui.selected.size) return;
    const service = ui.selected.values().next().value.split(":")[0];
    if (![...ui.selected].every(k => k.startsWith(service+":"))) return toast("请在同一服务内选择。",true);
    cmd = {kind:"jobs",service,action:"retry",bulk:true,ids:[...ui.selected].map(k=>decodeURIComponent(k.split(":")[1]))};
  } else {
    const [kind,service,id,action] = value.split(":");
    cmd = {kind,service,action,ids:[decodeURIComponent(id)]};
  }
  const {kind,service,action,ids} = cmd;
  const s = svc(service);
  const why = Demo.reason(s,ui.role,["retry","clone","rerun-failed"].includes(action));
  if (why) return toast(why,true);
  const row = s[kind].find(x=>x.id===ids[0]);
  if (!row || !services().includes(s)) return toast(explanations.not_found,true);
  const entity = {jobs:"任务",schedules:"调度",runs:"批次"}[kind];
  const title = bulk ? "重放所选死信" : ["pause","resume","cancel","retry","clone"].includes(action) ?
    actionInfo[action][0]+entity : actionInfo[action][0];
  const descriptions = {
    pause:kind==="runs"?"停止领取新条目，正在运行的任务可以完成。":"暂停自动触发，不中断正在运行的执行。",
    resume:kind==="runs"?"恢复领取尚未完成的条目。":"恢复自动触发。错过的时刻不会逐个补跑。",
    cancel:kind==="runs"?"未完成的任务会被取消，当前尝试失效。已结束的条目不变，此操作不可撤销。":"使当前任务不再执行。已发生的外部副作用不会回滚。",
    retry:"重置本轮尝试次数，保留历史和递增令牌。只表示重新入队，不代表执行成功。",
    clone:`保留原批次，为 ${row.items?.length || 0} 个原始输入创建新的独立批次。`,
    "rerun-failed":`仅为 ${row.items?.filter(j => j.status==="dead").length || 0} 个失败条目创建子批次，保留原记录。`,
    run:"接受一次手动执行，不改变下一次自动触发时间。提交后请查看运行历史。",
  };
  pending = {...cmd,scope:ui.scope,role:ui.role,source:db,back:panel==="detail"?selectedDetail:""};
  show("confirm",`确认${title}？`,`
    <div class="confirm-target">${icon("server",20)}<div><small>目标服务</small><b>${s.name} · ${s.service_name}</b></div></div>
    ${bulk ? `<p>共 ${ids.length} 个任务，逐条确认结果。单条失败不会回滚已重放的任务。</p>
      <div class="ids">${ids.map(id=>`<code>${esc(id)}</code>`).join("")}</div>` :
      facts([[entity,row.name || row.title || row.job_type],["ID",row.id]])}
    <p>${descriptions[action]}</p>
    <p class="soft">离线演示 · 不会向真实服务发送请求</p>`,
    button("back","","返回")+button("confirm","",`确认${title}`,actionInfo[action][1],action==="cancel"?"danger":"primary"));
}

function confirmChange() {
  const cmd = pending;
  if (!cmd || panel!=="confirm") return;
  pending = null;
  if (ui.scope!==cmd.scope || ui.role!==cmd.role || db!==cmd.source || !services().includes(svc(cmd.service))) {
    closePanel(); return toast("服务或权限已切换，操作已取消。",true);
  }
  const s = svc(cmd.service);
  const conflict = ui.conflict;
  ui.conflict = false;
  const result = Demo.apply(db,ui.role,{...cmd,conflict});
  const value = `${cmd.kind}:${keyed(cmd.service,cmd.ids[0])}`;
  if (result.error) {
    show("conflict","没有执行此次操作",`<div class="inline-error">${explanations[result.error]}</div>
      ${facts([["服务",s.name],["目标",cmd.ids[0]],["错误码",result.error]])}
      <p class="soft">没有自动重试，也没有将操作转发到其他服务。</p>`,
      button("close","","关闭")+button("detail",value,"查看当前记录","history","primary"));
    return;
  }
  ui.selected.clear();
  render();
  if (result.items) {
    const failed = result.items.filter(item=>item.error).length;
    show("receipt","重放回执",`<p>${s.name} · 已入队 ${result.items.length-failed} 项，失败 ${failed} 项</p>
      <div class="receipts">${result.items.map(item=>`<button class="receipt" ${data("detail",`jobs:${keyed(s.id,item.id)}`)}>
        <code>${item.id}</code><span class="${item.error?"negative":"good"}">${item.error?({fencing_mismatch:"所有权已变化",not_found:"任务不存在",invalid_state_transition:"批次已取消或状态已变"}[item.error] || "未重放"):"已重新入队"}</span>${icon("right",14)}</button>`).join("")}</div>
      <p class="soft">已入队不等于执行完成。点击任意回执可查看本轮尝试和保留的历史。</p>`,
      button("close","","完成","check","primary"));
    return;
  }
  if (result.accepted) {
    const run = result.accepted, owner = db;
    showDetail(value);
    toast("已受理 · 手动执行正在运行，排期不变。");
    setTimeout(() => {
      if (db!==owner) return;
      Demo.settle(db,s,run);
      if (offline(s)) {
        if (panel==="detail" && selectedDetail===value) showDetail(value);
        if (services().includes(s) && !dialog.open) toast("连接已中断，执行结果待恢复后核对。",true);
        return;
      }
      render();
      if (panel==="detail" && selectedDetail===value) {
        showDetail(value);
        toast("手动执行完成，可在历史记录中查看。");
      } else if (services().includes(s) && !dialog.open) toast(`${s.name} · 手动执行已完成。`);
    },2400);
    return;
  }
  if (result.child) {
    showDetail(detailKey("runs",result.child));
    return toast(`已创建新批次，包含 ${result.child.items.length} 项。`);
  }
  if (cmd.back) showDetail(cmd.back); else closePanel();
  toast(`${s.name} · ${cmd.action==="retry"?"任务已重新入队":actionInfo[cmd.action][0]+"操作已生效"}。`);
}

function updateList() {
  ui.page=0;
  ui.selected.clear();
  $("inventory").innerHTML = inventory();
  document.querySelector(".reset").hidden = !(ui.term || ui.type || ui.status || ui.run || ui.queue);
}

function refresh() {
  if (refreshing) return;
  refreshing = true;
  closePanel();
  $("main").setAttribute("aria-busy","true");
  $("main").innerHTML = `${titleRow("正在读取服务快照…")}<div class="skeleton" aria-label="正在加载"><i></i><i></i><i></i></div>`;
  setTimeout(()=>{
    ui.error = false;
    db.now += 5 * 1000;
    refreshing = false;
    $("main").removeAttribute("aria-busy");
    render();
    toast("已重新读取模拟快照。");
  },420);
}

async function copyId(value) {
  try {
    await navigator.clipboard.writeText(value);
    toast("已复制任务 ID。");
  } catch {
    show("copy","复制任务 ID",`<label class="local-search full"><input aria-label="任务 ID" id="copyField" readonly value="${esc(value)}"></label><p>浏览器未授权剪贴板，请手动复制。</p>`);
    $("copyField").select();
  }
}

function dispatch(act,v) {
  switch (act) {
    case "nav": return navigate(v);
    case "close": return closePanel();
    case "scopeMenu": return scopeMenu();
    case "scope": {
      const samePage = ui.view;
      ui.scope = v;
      navigate(samePage);
      return toast(`当前范围：${scopeName()}`);
    }
    case "roles": return rolesPanel();
    case "role": {
      ui.role = v;
      const back = selectedDetail;
      closePanel();
      render();
      if (back) showDetail(back);
      return toast("已切换为"+roles[v]+"。");
    }
    case "service": return servicePanel(v);
    case "menu": return show("nav","JobLoom",navigation(),"","nav-drawer");
    case "settings": return settingsPanel();
    case "guide": return guidePanel();
    case "applySettings": return applySettings();
    case "reset":
      db = Demo.create(); ui = initial(); navigate("overview");
      return toast("已恢复初始快照与只读权限。");
    case "recover":
      recover(offline(svc(v))?"draining":svc(v).degraded?"normal":"offline");
      render(); return servicePanel(v);
    case "metric": return navigate(v==="dead"?"dlq":"jobs",{status:v==="dead"?"":v});
    case "queue": {
      const [service,queue,status=""] = v.split(":");
      return navigate(status==="dead"?"dlq":"jobs",{queue:service+":"+queue,status:status==="dead"?"":status});
    }
    case "failed": return navigate("dlq",{run:v});
    case "members": return navigate("jobs",{run:v});
    case "detail": return showDetail(v);
    case "change": return askChange(v);
    case "bulk": return askChange("",true);
    case "confirm": return confirmChange();
    case "back": {
      const back = pending?.back;
      pending=null;
      return back ? showDetail(back) : closePanel();
    }
    case "pickGroup":
      ui.selected = new Set(filtered().filter(j=>j.service===v).slice(0,100).map(keyOf));
      $("inventory").innerHTML = inventory();
      return;
    case "clearPicks":
      ui.selected.clear(); $("inventory").innerHTML = inventory(); return;
    case "clear": return navigate(ui.view);
    case "page":
      ui.page+=Number(v); render(true); return;
    case "copy": return copyId(v);
    case "search": return searchPanel();
    case "refresh": return refresh();
  }
}

document.addEventListener("click",event=>{
  const node = event.target.closest("[data-act]");
  if (node) {
    event.preventDefault();
    if (!node.disabled) dispatch(node.dataset.act,node.dataset.value);
    return;
  }
  if (event.target.closest("button,input,label,select")) return;
  const row = event.target.closest("[data-open],[data-row]");
  if (row) dispatch(row.dataset.open?"detail":"queue",row.dataset.open || row.dataset.row);
});

document.addEventListener("change",e=>{
  const el = e.target, field = el.dataset.field;
  if (el.dataset.pick) return checkSelection(el.dataset.pick,el.checked);
  if (field==="modeSetting") { $("singleField").hidden = el.value!=="single"; return; }
  if (field==="period") {
    ui.period=el.value;
    render(); return;
  }
  if (["status","run","queue","type"].includes(field)) {
    ui[field]=el.value; updateList();
  }
});
document.addEventListener("input",e=>{
  if (e.target.id==="term") {ui.term=e.target.value; updateList();}
  if (e.target.id==="globalTerm") $("results").innerHTML = searchResults(e.target.value);
});
document.addEventListener("keydown",e=>{
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase()==="k" && panel!=="confirm") {
    e.preventDefault(); selectedDetail=""; searchPanel();
  }
  if (e.key==="Enter" && e.target.id==="globalTerm") {
    e.preventDefault(); $("results").querySelector("button")?.click();
  }
});
dialog.addEventListener("cancel",e=>{e.preventDefault();closePanel();});
dialog.addEventListener("click",e=>{
  if (e.target!==dialog) return;
  const b = dialog.getBoundingClientRect();
  if (e.clientX<b.left || e.clientX>b.right || e.clientY<b.top || e.clientY>b.bottom) closePanel();
});

document.addEventListener("pointermove",e=>{
  const bin = e.target.closest("[data-tip]");
  const tip = $("tip");
  tip.hidden = !bin || e.pointerType==="touch";
  if (tip.hidden) return;
  tip.textContent = bin.dataset.tip;
  tip.style.left = Math.min(e.clientX+12,innerWidth-tip.offsetWidth-12)+"px";
  tip.style.top = Math.max(e.clientY-42,6)+"px";
});
$("main").addEventListener("scroll",()=>$("tip").hidden=true);
render();
