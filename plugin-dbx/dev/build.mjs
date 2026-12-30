// Build the sidecar for the current host platform into ./build.
// 产物需复制到 bin/dbx-plugin-slowsql-viewer（与 manifest 的 executable 一致）。
import { spawnSync } from "node:child_process";
import { mkdirSync, copyFileSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), "..");
const out = path.join(root, "build");
const binDir = path.join(root, "bin");
mkdirSync(out, { recursive: true });
mkdirSync(binDir, { recursive: true });

const targets = {
  win32: { goos: "windows", goarch: process.arch === "arm64" ? "arm64" : "amd64", ext: ".exe" },
  darwin: { goos: "darwin", goarch: process.arch === "arm64" ? "arm64" : "amd64", ext: "" },
  linux: { goos: "linux", goarch: process.arch === "arm64" ? "arm64" : "amd64", ext: "" },
};
const target = targets[process.platform];
if (!target) throw new Error(`unsupported platform ${process.platform}`);

const name = "dbx-plugin-slowsql-viewer" + target.ext;
const result = spawnSync("go", ["build", "-o", path.join(out, name), "."], {
  cwd: path.join(root, "backend"),
  env: { ...process.env, CGO_ENABLED: "0", GOOS: target.goos, GOARCH: target.goarch },
  stdio: "inherit",
});
if ((result.status ?? 1) !== 0) process.exit(result.status ?? 1);
copyFileSync(path.join(out, name), path.join(binDir, name));
console.log("built", path.join(binDir, name));
