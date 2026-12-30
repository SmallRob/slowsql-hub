// UI DOM 自检：在 jsdom 中加载 ui/index.html，注入 mock dbxPlugin bridge，
// 用 hub 的真实 API 响应驱动渲染，断言卡片/趋势/列表/详情/上报可用。
// 用法：node dev/ui-dom.test.mjs [hubBaseUrl]
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { JSDOM } from "jsdom";

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), "..");
const hub = process.argv[2] || "http://127.0.0.1:18080";
const html = readFileSync(path.join(root, "ui", "index.html"), "utf8");
const calls = [];

async function hubFetch(method, params) {
  const map = {
    "slowsql/stats": "/api/stats", "slowsql/queries": "/api/queries",
    "slowsql/top": "/api/top", "slowsql/dimensions": "/api/dimensions",
    "slowsql/query": "/api/query", "slowsql/ingest": "/api/ingest",
    "slowsql/status": "/health",
  };
  let url = hub + (map[method] || "/health");
  if (method === "slowsql/query") url += "/" + params.id;
  if (method === "slowsql/ingest") {
    const r = await fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(params.body) });
    return r.json();
  }
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (k !== "connectionId" && v !== undefined && v !== null && v !== "") q.set(k, v);
  const r = await fetch(url + "?" + q.toString());
  return r.json();
}

const bridge = {
  ready: Promise.resolve(),
  locale: "zh-CN",
  context: { connectionId: "ui-test" },
  onContext() {},
  invoke: async (method, params) => { calls.push(method); return hubFetch(method, params); },
};

const dom = new JSDOM(html, { runScripts: "dangerously", pretendToBeVisual: true, beforeParse(win) { win.dbxPlugin = bridge; } });
const { window } = dom;
await new Promise(r => setTimeout(r, 1200));

function check(name, ok, detail) {
  console.log(`${ok ? "PASS" : "FAIL"} ${name}${detail ? " :: " + detail : ""}`);
  if (!ok) process.exitCode = 1;
}
const $ = s => window.document.querySelector(s);
const waitFor = async (fn, ms = 3000) => {
  const t0 = Date.now();
  while (Date.now() - t0 < ms) { if (fn()) return true; await new Promise(r => setTimeout(r, 100)); }
  return false;
};

check("invoke methods called", ["slowsql/stats", "slowsql/queries", "slowsql/top", "slowsql/dimensions"].every(m => calls.includes(m)), calls.join(","));
await waitFor(() => $("#tbody") && $("#tbody").querySelectorAll("tr").length > 0);
check("cards rendered", $("#cards") && $("#cards").querySelectorAll(".card").length === 8, $("#cards")?.querySelectorAll(".card").length + " cards");
check("chart rendered", $("#chart") && $("#chart").innerHTML.includes("<rect"), $("#chart")?.innerHTML.length + " chars");
check("top bars rendered", $("#topBars") && $("#topBars").querySelectorAll(".brow").length > 0, $("#topBars")?.querySelectorAll(".brow").length + " rows");
check("dims rendered", $("#dims") && $("#dims").querySelectorAll(".dimrow").length > 0, $("#dims")?.querySelectorAll(".dimrow").length + " rows");
check("query rows rendered", $("#tbody") && $("#tbody").querySelectorAll("tr[data-id]").length > 0, $("#tbody")?.querySelectorAll("tr[data-id]").length + " rows");
check("status live", $("#liveText")?.textContent.includes("服务在线"), $("#liveText")?.textContent);

// 点击列表行 -> 详情弹窗
const firstRow = $("#tbody")?.querySelector("tr[data-id]");
if (firstRow) {
  firstRow.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
  await waitFor(() => $("#detailModal")?.classList.contains("on"));
  check("detail modal opens", $("#detailModal")?.classList.contains("on") && $("#dSql")?.textContent.length > 0, $("#dSql")?.textContent.slice(0, 50));
}

// 上报按钮 -> ingest
$("#openIngest")?.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
check("ingest modal opens", $("#ingestModal")?.classList.contains("on"));
$("#doIngest")?.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
await waitFor(() => $("#ingestResult")?.textContent.includes("accepted"));
check("ingest invoked", calls.includes("slowsql/ingest") && $("#ingestResult")?.textContent.includes("accepted"), $("#ingestResult")?.textContent.slice(0, 100));

window.close();
