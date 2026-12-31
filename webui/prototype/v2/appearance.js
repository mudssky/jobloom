// Set the theme before first paint. In an iframe matchMedia uses the colour
// scheme of the embedding element. We don't inspect or message its parent.
"use strict";
const appearance = (() => {
  const root = document.documentElement;
  const params = new URLSearchParams(location.search);
  const media = matchMedia("(prefers-color-scheme: dark)");
  const layouts = ["preview", "standalone", "embed"];
  const themes = ["light", "dark", "auto"];
  function layout(value) {
    if (layouts.includes(value)) root.dataset.layout = value;
  }
  function theme(value) {
    if (!themes.includes(value)) return;
    root.dataset.theme = value;
    root.dataset.tone = value === "auto" ? (media.matches ? "dark" : "light") : value;
  }
  layout(layouts.includes(params.get("layout")) ? params.get("layout") : "preview");
  theme(themes.includes(params.get("theme")) ? params.get("theme") : "auto");
  media.addEventListener("change", () => theme(root.dataset.theme));
  return {layout, theme};
})();
