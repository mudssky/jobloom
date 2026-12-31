// The same offline JobLoom data and command handlers back both layouts.
// Only this file knows about the example host. Switching the shell does not
// resubmit jobs, change the service, re-render filters or discard a selection.
"use strict";
(() => {
  const root = document.documentElement;
  const mounted = root.dataset.layout === "embed";
  const requested = new URLSearchParams(location.search).get("service");
  if (requested && svc(requested)) {
    ui.scope = requested;
    ui.mode = "single";
  }

  Object.assign(icons, {
    sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5"/>',
    moon: '<path d="M20.8 14A9 9 0 0 1 10 3.2 9 9 0 1 0 20.8 14Z"/>',
    system: '<rect x="2" y="3" width="20" height="14" rx="2"/><path d="M12 17v4m-4 0h8"/>',
    panel: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M9 4v16"/>',
    window: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 9h18"/>',
    book: '<path d="M3 3.5h5q4 0 4 3 0-3 4-3h5V19h-5q-4 0-4 2-1-2-4-2H3zM12 7v14"/>',
    feed: '<circle cx="5" cy="19" r="1"/><path d="M4 11a9 9 0 0 1 9 9M4 4a16 16 0 0 1 16 16"/>',
    image: '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="8" cy="8" r="1.5"/><path d="m21 15-5-5L5 21"/>',
    stack: '<path d="M3 6h18M3 12h11M3 18h9"/><path d="m17 11 5 4-5 4z"/>',
    pulse: '<path d="M2 12h5l3-8 4 16 3-8h5"/>',
    dots: '<path d="M5 12h.01M12 12h.01M19 12h.01" stroke-width="3.6"/>',
    expand: '<path d="M4 9V4h5m6 0h5v5M4 15v5h5m6 0h5v-5"/>',
    shrink: '<path d="M4 9h5V4m6 0v5h5M4 15h5v5m6 0v-5h5"/>',
  });
  const logo = `<svg class="host-logo" viewBox="0 0 32 32" fill="none" aria-hidden="true">
    <path d="M4 7 15.8 2 28 7 16 12Z" fill="currentColor"/>
    <path d="m4 11 10 4.2v13L4 24zm24 0-10 4.2v13L28 24z" fill="currentColor"/>
    <path d="M18 15.2 28 11v5l-10 4.2Z" fill="var(--host-paper)"/>
  </svg>`;
  const command = (act, label, glyph, cls = "icon-btn", withText = false) =>
    `<button type="button" class="${cls}" data-shell="${act}" aria-label="${label}" title="${label}">
      ${icon(glyph,18)}${withText ? `<span>${label}</span>` : ""}
    </button>`;
  const spaces = {
    library: ["内容库", "book", "catalog", "web.fetch"],
    feeds: ["订阅源", "feed", "catalog", "feed.sync"],
    media: ["媒体库", "image", "media", "media.cover"],
  };
  function hostNav() {
    const row = (id, name, glyph) => command(id, name, glyph, "host-row", true);
    return `<nav class="host-nav" aria-label="业务导航">
      <div class="host-section">内容管理</div>
      ${Object.entries(spaces).map(([id, [name, glyph]]) => row(id, name, glyph)).join("")}
      <div class="host-section">系统管理</div>
      <button class="host-row" data-shell="tasks" aria-current="page" aria-label="任务中心" title="任务中心">${icon("stack",18)}<span>任务中心</span></button>
      ${row("health", "服务状态", "pulse")}
    </nav>
    <div class="host-foot">
      ${row("settings", "演示设置", "sliders")}
      ${row("guide", "使用指南", "info")}
      <div class="offline-label">${dot("neutral")}<span>示例宿主 · 模拟数据</span></div>
    </div>`;
  }

  if (!mounted) {
    $("workspace").innerHTML = `<div class="host-brand">${logo}<strong>拾页</strong>${command("fold","收起宿主侧栏","panel")}</div>${hostNav()}`;
    document.querySelector('[data-shell="fold"]').setAttribute("aria-expanded", "true");
    $("breadcrumb").innerHTML = `${command("hostMenu","打开宿主导航","menu","icon-btn host-menu")}
      <span class="host-path">系统管理 ${icon("right",14)}</span><b>任务中心</b>
      <span class="byline">${document.querySelector(".weave").outerHTML} JobLoom</span>`;
  }
  $("quickTools").innerHTML = (mounted ? "" : command("canvas", "仅显示任务面板", "expand")) +
    command("options", "更多选项", "dots");
  const layouts = [["preview","panel","宿主嵌入"], ["standalone","window","独立运行"]];
  const themes = [["light","sun","浅色"], ["dark","moon","深色"], ["auto","system", mounted ? "跟随宿主" : "跟随系统"]];
  const picker = (name, label, options) => `<div class="picker ${name}" role="group" aria-label="${label}">
    ${options.map(([value,glyph,caption]) => `<button data-${name}="${value}" aria-label="${caption}" title="${caption}">
      ${icon(glyph,16)}<span>${caption}</span></button>`).join("")}
    </div>`;
  $("displayTools").innerHTML = `${mounted ? "" : picker("layout","预览布局", layouts)}
    ${picker("theme","颜色模式",themes)}
    ${command("appearance","外观与布局","sun","icon-btn compact-appearance")}`;

  function sync() {
    for (const key of ["layout","theme"]) {
      for (const button of document.querySelectorAll(`button[data-${key}]`)) {
        button.setAttribute("aria-pressed", String(button.dataset[key] === root.dataset[key]));
      }
    }
    const canvas = document.querySelector('[data-shell="canvas"]');
    if (canvas) {
      const bare = root.dataset.layout === "embed";
      canvas.title = bare ? "返回宿主预览" : "仅显示任务面板";
      canvas.setAttribute("aria-label", canvas.title);
      canvas.innerHTML = icon(bare ? "shrink" : "expand",17);
    }
    const active = themes.find(([value]) => value === root.dataset.theme);
    const compact = document.querySelector(".compact-appearance");
    compact.innerHTML = icon(active[1],18);
    compact.setAttribute("aria-label","外观与布局，当前"+active[2]);
  }
  sync();

  function appearancePanel() {
    show("appearance", "外观与布局", `
      ${mounted ? "" : `<h3>预览布局</h3>${picker("layout","预览布局",layouts)}`}
      <h3>颜色模式</h3>${picker("theme","颜色模式",themes)}
      <p class="soft">${mounted ? "跟随宿主时，页面采用外层框架的配色偏好。" : "嵌入时由业务系统提供侧栏，任务中心仅保留横向导航。切换外观不会清空已选任务。"} </p>`,
      button("refresh","","刷新快照","refresh","compact-refresh") + button("close","","完成","check","primary"),"appearance-panel");
    sync();
  }

  function options() {
    show("options","更多选项",`<div class="choice-list">
      ${command("appearance","外观与布局","system","option",true)}
      ${command("settings","演示设置","sliders","option",true)}
      ${command("guide","使用指南","info","option",true)}
    </div><p class="soft">JobLoom · 当前为离线模拟数据</p>`);
  }

  function hostSection(id) {
    // A lightweight host drill-down, never an alternate source of permissions.
    const [name, , service, queue] = spaces[id];
    const s = svc(service);
    const allowed = services().includes(s) && !ui.error;
    const summary = Demo.counts(s.jobs.filter(j => j.queue === queue));
    show("hostSection",name,`<p class="soft">拾页 · 业务系统示例</p>
      <h4>关联的后台任务</h4>
      ${allowed ? facts([["服务",s.name],["队列",queue],["待执行",summary.pending],["运行中",summary.running],["死信",summary.dead]]) :
        "<p>对应服务不在当前可查看的范围内。</p>"}`,
      button("close","","返回任务中心")+(allowed ? button("queue",service+":"+queue,"查看关联任务","arrow","primary") : ""));
  }

  const actions = {
    fold() {
      const folded = root.toggleAttribute("data-folded");
      const control = document.querySelector('[data-shell="fold"]');
      control.title = folded ? "展开宿主侧栏" : "收起宿主侧栏";
      control.setAttribute("aria-label", control.title);
      control.setAttribute("aria-expanded", String(!folded));
    },
    hostMenu() { show("hostMenu","拾页",hostNav(),"","nav-drawer"); },
    canvas() {
      appearance.layout(root.dataset.layout === "embed" ? "preview" : "embed");
      sync();
    },
    tasks() { closePanel(); $("main").focus({preventScroll:true}); },
    health() {
      if (ui.error) { closePanel(); return toast("请先重新读取服务快照。",true); }
      show("health","服务状态",healthBlock());
    },
    settings: settingsPanel,
    guide: guidePanel,
    appearance: appearancePanel,
    options,
  };
  document.addEventListener("click", event => {
    const el = event.target.closest("button[data-layout],button[data-theme],button[data-shell]");
    if (!el) return;
    const {layout, theme, shell} = el.dataset;
    if (layout && !mounted) appearance.layout(layout);
    if (theme) appearance.theme(theme);
    if (layout || theme) {
      sync();
      $("tip").hidden = true;
    } else if (Object.hasOwn(spaces,shell)) {
      hostSection(shell);
    } else if (Object.hasOwn(actions,shell)) actions[shell]();
  });
})();
