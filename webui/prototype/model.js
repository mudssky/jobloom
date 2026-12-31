// A deliberately offline model. All counters, charts and lists use these same
// synthetic objects. IDs may repeat across services, so never look up an ID alone.
"use strict";

const Demo = (() => {
  const second = 1000, minute = 60 * second;
  const epoch = Date.parse("2026-12-28T06:32:00Z");
  const states = ["pending", "running", "retry_wait", "completed", "dead", "cancelled"];
  const terminal = new Set(["completed", "dead", "cancelled"]);
  const labels = {
    pending: "待执行", running: "运行中", retry_wait: "等待重试", dead: "死信", completed: "已完成",
    cancelled: "已取消", paused: "已暂停", failed: "失败", partial_failed: "部分失败",
    retry: "等待重试", lost: "已失效", skipped: "已跳过", active: "已启用", uncertain: "待核实",
    leader: "主节点", standby: "备用节点", single: "单实例", unavailable: "不可用",
    manual: "手动", schedule: "自动", event: "事件",
    sqlite: "SQLite", postgres: "PostgreSQL", redis: "Redis", redis_memory_fallback: "Redis → Memory",
  };
  const queues = {
    "web.fetch": ["抓取网页", "page.collect", "解析正文", "http_429"],
    "media.cover": ["获取封面", "cover.fetch", "下载图片", "timeout"],
    "search.index": ["建立索引", "index.update", "写入分片", "index_busy"],
    "feed.sync": ["同步订阅", "feed.pull", "合并条目", "http_503"],
    "audio.convert": ["音频转码", "audio.encode", "转换音轨", "format_unknown"],
  };

  function service(id, name, backend, leader, seed) {
    return {
      id, name, seed, instance_id: id + "-0" + seed,
      service_name: id, backend_mode: backend, leadership: leader,
      degraded: backend === "redis_memory_fallback",
      // This is an explicit fault simulator, not a guess based on the health badge.
      recovery: backend === "redis_memory_fallback" ? "offline" : "normal",
      snapshot: epoch, jobs: [], runs: [], schedules: [],
    };
  }

  function counts(jobs) {
    const totals = Object.fromEntries(states.map(k => [k, 0]));
    for (const job of jobs) totals[job.status]++;
    return totals;
  }

  function summary(r) {
    const c = counts(r.items);
    const done = c.completed + c.dead + c.cancelled;
    const total = r.items.length;
    let status = r.started_at ? "running" : "pending";
    if (r.control_status === "cancelled") status = "cancelled";
    else if (done === total) status = c.completed === total ? "completed" : c.completed ? "partial_failed" : "failed";
    return { ...c, done, total, status, finished: done === total };
  }

  function attempt(j, status, at, end, error = "") {
    j.fencing_token = (BigInt(j.fencing_token) + 1n).toString();
    j.attempts++;
    j.history.push({
      attempt_no: j.fencing_token, fencing_token: j.fencing_token, job_id: j.id, status,
      phase: queues[j.queue][2], error_code: error, started_at: at, finished_at: end,
    });
  }

  function addJob(db, svc, queue, status, parent, age, index) {
    const serial = svc.jobs.length + 1;
    // Same ID space in every service by design. Never borrow another service's row.
    const id = "job_" + ((serial * 3967 + 334301) % 16777216).toString(16).padStart(6, "0");
    const finish = db.now - age;
    const started = status === "running" ? finish : finish - 18 * second;
    const job = {
      id, service: svc.id, queue, job_type: queues[queue][1], status, run_id: parent?.id || "",
      priority: index % 7 === 0 ? 10 : 0, max_attempts: 3, attempts: 0, history: [],
      fencing_token: status === "dead" && parent?.id==="run_343" && !index ? "9007199254740992" : "0",
      created_at: parent?.created_at ?? (started - minute), run_at: parent?.created_at ?? (started - minute),
      started_at: null, finished_at: terminal.has(status) ? finish : null,
    };
    if (!["pending", "cancelled"].includes(status)) {
      job.started_at = started;
      const reason = queues[queue][3];
      if (status === "dead") {
        attempt(job, "retry", started, started + second, "timeout");
        attempt(job, "retry", started + 5 * second, started + 7 * second, reason);
        attempt(job, "failed", started + 11 * second, finish, reason);
      } else if (status === "retry_wait") {
        attempt(job, "retry", started, finish, reason);
        job.run_at = db.now + (index + 1) * 25 * second;
      } else {
        attempt(job, status, started, job.finished_at);
      }
    }
    if (parent) parent.items.push(job);
    svc.jobs.push(job);
    return job;
  }

  // Build timestamps from a piecewise activity profile rather than inventing
  // a graph. The visible bars are derived only from retained terminal attempts.
  function completionAges(queue, amount, parent) {
    const lane = Object.keys(queues).indexOf(queue);
    const width = parent ? 51 : 83;
    const weights = Array.from({length:width}, (_, i) => {
      const base = 1 + 0.32*Math.sin(0.53*i+lane) + 0.21*Math.cos(i*1.78+lane);
      if (lane===0) return base * (i < 6 ? .46 : (i>14 && i<31 ? 1.42 : .91));
      if (lane===1) return i<3 ? 0 : base * (i>8 && i<32 ? 1.64 : .36);
      if (lane===2) return base * (i<22 ? 1.3 : .76);
      if (lane===3) return base * (i%5>=2 ? .13 : 2.6);
      return base * (i>10 && i<25 ? 2.3 : .23);
    });
    const total = weights.reduce((a,b) => a+b,0);
    let index=0, lo=0;
    return Array.from({length:amount}, (_, i) => {
      const target = (i+.5)*total/amount;
      while (index<width-1 && target>=lo+weights[index]) lo+=weights[index++];
      return Math.round((index+(target-lo)/weights[index])*60)*second;
    });
  }

  function populate(db, svc, queue, totals, parent = null) {
    const lane = Object.keys(queues).indexOf(queue);
    const completion = completionAges(queue, totals.completed || 0, parent);
    let n = 0;
    for (const [status, amount] of Object.entries(totals)) {
      for (let i = 0; i < amount; i++) {
        let age = completion[i];
        if (status === "running") age = (48 + (i * 11 + lane) % 108) * second;
        if (status === "pending") age = (25 + n * 2) * second;
        if (status === "retry_wait") age = (6 + i * 3) * second;
        if (status === "dead" || status === "cancelled") age = (2 + i * 5 + lane + (parent?.offset || 0)) * minute;
        addJob(db, svc, queue, status, parent, age, i);
        n++;
      }
    }
  }

  const nextRunID = svc => "run_" + ({catalog:341, media:286, index:107}[svc.id] + svc.runs.length);

  function batch(db, svc, title, queue, capacity, totals, control = "active") {
    const offset = svc.runs.length * 3 + svc.seed;
    const r = {
      service: svc.id, id: nextRunID(svc), title, queue, task_type: queues[queue][1],
      run_concurrency: capacity, control_status: control, created_at: db.now - (62 + offset) * minute,
      started_at: db.now - (61 + offset) * minute, items: [], parent_run_id: "", offset,
    };
    svc.runs.push(r);
    populate(db, svc, queue, totals, r);
    if (summary(r).finished) r.finished_at = Math.max(...r.items.map(j => j.finished_at));
    return r;
  }

  function schedule(db, svc, id, name, cron, minutes, next, failures = 0, paused = false) {
    const due = db.now + next * minute;
    const history = Array.from({length: 5}, (_, i) => {
      const start = due - (i + 1) * minutes * minute;
      return {
        id: "tick_" + id + "_" + (193 - i), schedule_id: id, trigger_source: "schedule",
        status: i < failures ? "failed" : "completed", instance_id: svc.instance_id,
        started_at: start, finished_at: start + (25 - i * 4) * second, scheduled_for: start,
      };
    });
    svc.schedules.push({
      service: svc.id, id, name, cron_expr: cron, interval_seconds: cron ? null : minutes * 60,
      mode: svc.id === "catalog" ? "leader" : "cas", timezone: "Asia/Shanghai", enabled: true,
      paused, next_run_at: due, consecutive_failures: failures, history,
    });
  }

  function create(empty = false) {
    const catalog = service("catalog", "内容采集", "postgres", "leader", 2);
    const media = service("media", "媒体处理", "redis_memory_fallback", "unavailable", 3);
    const index = service("index", "搜索索引", "sqlite", "single", 1);
    const db = {now: epoch, services: [catalog, media, index], empty, remoteReplies: new Map()};
    if (empty) return db;
    batch(db, catalog, "站点增量抓取", "web.fetch", 12, {completed: 228, running: 8, pending: 59, retry_wait: 3, dead: 2});
    batch(db, catalog, "订阅源校对", "feed.sync", 5, {completed: 51, pending: 29}, "paused");
    batch(db, catalog, "周刊归档补采", "web.fetch", 4, {completed: 38, dead: 2});
    batch(db, catalog, "旧站抓取", "web.fetch", 2, {cancelled: 9, dead: 1}, "cancelled");
    batch(db, media, "剧集封面补全", "media.cover", 6, {completed: 124, pending: 28, running: 4, retry_wait: 2, dead: 2});
    batch(db, media, "音轨规格转换", "audio.convert", 4, {completed: 29, pending: 6, running: 3, retry_wait: 1, dead: 1});
    batch(db, index, "全文索引重建", "search.index", 8, {completed: 180, pending: 14, running: 6});
    populate(db, catalog, "web.fetch", {completed: 343, pending: 27, running: 3, retry_wait: 4});
    populate(db, catalog, "feed.sync", {completed: 91, pending: 3, running: 1});
    populate(db, media, "media.cover", {completed: 172, pending: 10, running: 2, retry_wait: 2});
    populate(db, media, "audio.convert", {completed: 54, pending: 2, running: 1});
    populate(db, index, "search.index", {completed: 218, pending: 6, running: 2});
    schedule(db, catalog, "refresh.feed", "订阅源增量扫描", "*/5 * * * *", 5, 3);
    schedule(db, catalog, "sync.catalog", "更新站点目录", "0 * * * *", 60, 28);
    schedule(db, catalog, "archive.clean", "清理临时页面", "0 3 * * *", 1440, 748, 0, true);
    schedule(db, media, "cover.sync", "拉取封面元数据", "*/15 * * * *", 15, -2, 2);
    schedule(db, media, "audio.scan", "检查转码输出", "", 20, 8, 1);
    schedule(db, index, "rebuild.delta", "合并增量索引", "", 10, 6);
    schedule(db, index, "index.snapshot", "写入索引快照", "0 */2 * * *", 120, 88);
    verify(db);
    return db;
  }

  function verify(db) {
    for (const svc of db.services) {
      const c = counts(svc.jobs);
      console.assert(Object.values(c).reduce((sum, n) => sum + n, 0) === svc.jobs.length, "state totals");
      console.assert(new Set(svc.jobs.map(j => j.id)).size === svc.jobs.length, "duplicate local ID");
      for (const r of svc.runs) {
        const a = summary(r);
        console.assert(a.done + a.pending + a.running + a.retry_wait === a.total && a.running <= r.run_concurrency, "run slots", r.id);
        console.assert(r.items.every(j => j.service === svc.id && j.run_id === r.id), "wrong run scope");
        console.assert(a.finished === Boolean(r.finished_at), "run finish mismatch");
      }
      console.assert(svc.jobs.every(j => terminal.has(j.status) === Boolean(j.finished_at)
        && (!j.started_at || j.created_at <= j.started_at) && (!j.finished_at || j.finished_at >= j.created_at)
        && j.history.every(a => a.started_at >= j.created_at && (!a.finished_at || a.started_at <= a.finished_at))), "timeline");
    }
  }

  function reason(svc, role, replay = false) {
    if (role === "reader") return "当前为只读模式";
    if (replay && role !== "operator") return "当前角色没有重放权限";
    if (svc.id === "index") return "上游仅授予读取权限";
    if (svc.recovery === "offline") return "等待 Redis 恢复，暂不可写";
    return "";
  }

  function mutateJob(db, svc, j, retry) {
    const r = svc.runs.find(r => r.id === j.run_id);
    if (retry) {
      if (j.status !== "dead" || r?.control_status === "cancelled") return "invalid_state_transition";
      j.status = "pending";
      j.attempts = 0; j.run_at = db.now; j.finished_at = null;
      if (r) r.finished_at = null;
    } else {
      if (terminal.has(j.status)) return "invalid_state_transition";
      if (j.status === "running") Object.assign(j.history.at(-1), {status: "lost", finished_at: db.now});
      j.fencing_token = (BigInt(j.fencing_token) + 1n).toString();
      j.status = "cancelled"; j.finished_at = db.now;
      if (r && summary(r).finished) r.finished_at = db.now;
    }
    return "";
  }

  function mutateRun(db, svc, r, action) {
    const summaryNow = summary(r);
    if (action === "clone" || action === "rerun-failed") {
      const items = r.items.filter(j => action === "clone" || j.status === "dead");
      if (!items.length) return {error: "invalid_argument"};
      const child = {
        ...r, id: nextRunID(svc), title: r.title + (action === "clone" ? " · 副本" : " · 失败重跑"),
        parent_run_id: r.id, rerun_kind: action === "clone" ? "clone" : "failed",
        items: [], control_status: "active", created_at: db.now, started_at: null, finished_at: null,
      };
      for (const [i, j] of items.entries()) {
        const fresh = addJob(db, svc, j.queue, "pending", child, 0, i);
        fresh.priority = j.priority;
      }
      svc.runs.unshift(child);
      return {child};
    }
    if (summaryNow.finished || (action === "pause" && r.control_status === "paused")
      || (action === "resume" && r.control_status !== "paused")) return {error: "invalid_state_transition"};
    if (action === "cancel") {
      r.control_status = "cancelled";
      for (const job of r.items) if (!terminal.has(job.status)) mutateJob(db, svc, job, false);
      r.finished_at = db.now;
    } else r.control_status = action === "pause" ? "paused" : "active";
    return {};
  }

  function apply(db, role, command) {
    const {service, kind, ids, action, bulk, conflict} = command;
    const allowed = {jobs:["retry","cancel"],runs:["pause","resume","cancel","clone","rerun-failed"],schedules:["run","pause","resume"]};
    if (!Object.hasOwn(allowed, kind) || !allowed[kind].includes(action)
      || (bulk && (kind!=="jobs" || action!=="retry")) || !Array.isArray(ids)
      || (!bulk && ids.length!==1) || !ids.length || new Set(ids).size!==ids.length || ids.length>100
      || ids.some(id => typeof id!=="string" || !id.trim() || /[\u0000-\u001f\u007f]/.test(id) || [".",".."].includes(id) || /[\/\\]/.test(id)))
      return {error:"invalid_argument"};
    const svc = db.services.find(s => s.id === service);
    if (!svc || !["operator","controller","reader"].includes(role) || reason(svc, role, ["clone", "rerun-failed", "retry"].includes(action))) return {error:"forbidden"};
    const row = svc[kind]?.find(x => x.id === ids[0]);
    if (!bulk && !row) return {error:"not_found"};
    if (conflict && !bulk) return {error:action==="run"?"schedule_already_running":kind==="jobs"?"fencing_mismatch":"invalid_state_transition"};
    db.now += second;
    let result = {};
    if (kind === "jobs") {
      if (bulk) {
        result.items = ids.map((id,i) => {
          if (conflict && i===0) return {id,error:"fencing_mismatch"};
          const job = svc.jobs.find(j => j.id === id);
          return {id, error: job ? mutateJob(db, svc, job, true) : "not_found"};
        });
      } else result.error = mutateJob(db, svc, row, action === "retry");
    } else if (kind === "runs") {
      result = mutateRun(db, svc, row, action);
    } else if (action === "run") {
      if (row.history.some(r => r.status === "running")) return {error:"schedule_already_running"};
      const accepted = {schedule_id: row.id, id:"manual_" + db.now, instance_id:svc.instance_id,
        trigger_source:"manual", status:"running", started_at:db.now, finished_at:null, scheduled_for:null};
      row.history.unshift(accepted);
      result.accepted = accepted;
    } else row.paused = action === "pause";
    verify(db);
    return result;
  }

  function reconcile(db, s) {
    if (s.recovery === "offline") return;
    for (const t of s.schedules) {
      for (const run of t.history) {
        const reply = db.remoteReplies.get(run);
        if (!reply) continue;
        Object.assign(run,reply);
        t.consecutive_failures = 0;
        db.remoteReplies.delete(run);
      }
    }
  }

  // Simulate delivery of a remote execution record. A disconnected viewer
  // cannot infer completion; only a new read of this exact service resolves it.
  function settle(db, s, run) {
    if (run.status !== "running") return;
    db.now += 2 * second;
    db.remoteReplies.set(run,{status:"completed",finished_at:db.now});
    reconcile(db,s);
  }

  return { create, counts, summary, apply, verify, settle, reconcile, reason, labels, states, terminal, queues, minute };
})();
