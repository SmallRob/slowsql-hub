// 端到端自检：启动 slowsql-hub（若未启动则跳过 ingest 依赖），
// 通过 stdio JSON-RPC 驱动本插件 sidecar，验证 connection/test 与各 slowsql/* 代理方法。
// 用法：node dev/e2e.mjs [hubBaseUrl]  默认 http://127.0.0.1:18080
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), "..");
const hub = process.argv[2] || "http://127.0.0.1:18080";
const bin = path.join(root, "bin", process.platform === "win32" ? "dbx-plugin-slowsql-viewer.exe" : "dbx-plugin-slowsql-viewer");

const child = spawn(bin, [], { stdio: ["pipe", "pipe", "pipe"] });
let buffer = "";
const pending = new Map();
child.stdout.on("data", chunk => {
  buffer += chunk.toString();
  let idx;
  while ((idx = buffer.indexOf("\n")) >= 0) {
    const line = buffer.slice(0, idx).trim(); buffer = buffer.slice(idx + 1);
    if (!line) continue;
    const msg = JSON.parse(line);
    const resolve = pending.get(msg.id);
    if (resolve) { pending.delete(msg.id); resolve(msg); }
  }
});
child.stderr.on("data", d => process.stderr.write("[sidecar] " + d.toString()));
let seq = 0;
function rpc(method, params) {
  const id = ++seq;
  return new Promise((resolve, reject) => {
    pending.set(id, resolve);
    child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
    setTimeout(() => { if (pending.delete(id)) reject(new Error("timeout " + method)); }, 10000);
  });
}

const [, host, port] = hub.match(/^https?:\/\/([^:/]+):?(\d*)/) || [];
const cfg = { external_config: { hub_host: host || "127.0.0.1", hub_port: Number(port || 80) || 8080 } };

let failed = false;
function check(name, ok, detail) {
  console.log(`${ok ? "PASS" : "FAIL"} ${name}${detail ? " :: " + detail : ""}`);
  if (!ok) failed = true;
}

try {
  const init = await rpc("plugin/initialize", { host: { protocolVersions: [1] } });
  check("plugin/initialize", !init.error, init.error ? JSON.stringify(init.error) : "");

  const test = await rpc("connection/test", { connection: cfg });
  check("connection/test", !test.error && test.result?.success, JSON.stringify(test.error || test.result));

  const connect = await rpc("connection/connect", { connectionId: "e2e-conn", connection: { id: "e2e-conn", ...cfg } });
  check("connection/connect", !connect.error, JSON.stringify(connect.error || ""));

  for (const [method, params, field] of [
    ["slowsql/stats", { range: "24h" }, "total"],
    ["slowsql/queries", { range: "all", limit: 10 }, "total"],
    ["slowsql/top", { range: "all", by: "avg", limit: 5 }, "top"],
    ["slowsql/dimensions", { range: "all" }, "users"],
    ["slowsql/status", {}, "health"],
  ]) {
    const res = await rpc(method, { connectionId: "e2e-conn", ...params });
    const ok = !res.error && res.result && field in res.result;
    check(method, ok, ok ? JSON.stringify(res.result).slice(0, 160) : JSON.stringify(res.error || res.result));
  }

  const detail = await rpc("slowsql/query", { connectionId: "e2e-conn", id: 1 });
  check("slowsql/query", !detail.error && detail.result?.id === 1, JSON.stringify(detail.error || detail.result).slice(0, 120));

  const ingest = await rpc("slowsql/ingest", { connectionId: "e2e-conn", body: {
    service: "e2e-check", statement: "SELECT * FROM e2e_probe WHERE id = 1", duration_ms: 123.4, rows_examined: 7
  }});
  check("slowsql/ingest", !ingest.error && ingest.result?.accepted >= 1, JSON.stringify(ingest.error || ingest.result));
} catch (e) {
  console.error("E2E ERROR:", e);
  failed = true;
} finally {
  child.kill();
}
process.exit(failed ? 1 : 0);
