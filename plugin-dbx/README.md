# SlowSQL Hub Viewer（DBX 插件）

DBX 工作台内的慢 SQL 分析 UI 插件，属于 [slowsql-hub](../../README.md) 项目的 DBX 集成部分。插件本身不接收数据、不落库，只通过 Sidecar 代理读取常驻服务 [`hub`](../../hub) 的 REST API。

> SDK 骨架参考了公开示例 [`yiqiui/dbx-plugin-otel`](https://github.com/yiqiui/dbx-plugin-otel)。

## 为什么这样设计

- 慢 SQL 接收端需要独立于工作台生命周期常驻运行，因此由 `hub` 容器负责接收/存储/巡检。
- 本插件只提供 DBX 内的分析界面与连接入口，**不新增对外服务入口**：hub 只需在 DBX 宿主内可达（可只绑 `127.0.0.1`）。
- 工作台 UI 沙箱无网络访问，所有 API 调用都走插件 Sidecar（`backend`）HTTP 代理；Sidecar 通过 `window.dbxPlugin.invoke` 暴露方法给 UI。

## 数据流

```
OTLP 采集器 / 脚本 ──▶ slowsql-hub（独立容器，常驻，SQLite）
                              │ REST API /api/*
DBX 工作台 UI（沙箱，无网络）── invoke ──▶ 插件 Sidecar ──┘ HTTP 代理（同机/同网）
```

## 插件方法（backend）

| 方法 | 说明 |
| --- | --- |
| `connection/test` | 探测 hub `/health`，返回连通性与 endpoint |
| `connection/connect` | 保存连接配置并探活 |
| `connection/disconnect` | 移除连接配置 |
| `slowsql/status` | hub 健康状态（供 UI 顶部状态灯） |
| `slowsql/stats` | 统计卡 + 时序桶 → `/api/stats` |
| `slowsql/queries` | 分页列表 → `/api/queries` |
| `slowsql/top` | 指纹聚合排行 → `/api/top` |
| `slowsql/dimensions` | 维度分布 → `/api/dimensions` |
| `slowsql/query` | 单条详情 → `/api/query/<id>` |
| `slowsql/pool` | 连接池水位与告警 → `/api/pool` |
| `slowsql/datasources` | 巡检数据源列表（密码脱敏） → `/api/datasources` |
| `slowsql/datasource/*` | 数据源新增/删除/测试/启停/立即巡检 |
| `slowsql/ingest` | 直接上报 → `POST /api/ingest` |
| `slowsql/purge` | 清理过期数据 → `POST /api/purge` |

响应以 `json.RawMessage` 原样透传 hub 的 JSON，避免双端 schema 漂移。

## 连接配置

新建 DBX 连接，选择 `SlowSQL Hub` 提供方：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `display_name` | SlowSQL Hub | 连接名 |
| `hub_host` | 127.0.0.1 | 运行 hub 的主机（从 DBX 宿主可达） |
| `hub_port` | 8080 | hub HTTP 端口 |
| `ingest_token` | 空 | 与 hub 的 `SLOWSQL_HUB_TOKEN` 一致 |

也可不建连接：若 Sidecar 环境变量 `SLOWSQL_HUB_HOST` / `SLOWSQL_HUB_PORT` / `SLOWSQL_HUB_TOKEN` 有值，直接打开 workbench 即用默认配置（适合单机固定部署）。连接配置优先于环境变量。

## 构建与打包

在 `plugin-dbx/` 目录下执行：

```bash
npm run build          # 需要 Go 1.25+；产物 build/ + bin/dbx-plugin-slowsql-viewer
npm run package        # 需要 dbx-plugin CLI；产出 dist/*.dbxp
```

宿主为 Linux x86_64 时，在目标机原生构建（DBX CLI 对含 Go 后端的插件强制 target == 构建主机）：

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o bin/dbx-plugin-slowsql-viewer ./backend
```

插件包需按 DBX 官方流程签名后安装；签名私钥不要提交到仓库。`scripts/sign-package.py` 为本地辅助脚本，密钥默认读取本机 `%APPDATA%` 下的 DBX 配置。

## 验证要点

- `connection/test` 在 hub 运行时返回 `success: true`，未运行时给出明确错误。
- 打开 workbench：统计卡、趋势、指纹热点、维度、列表有数据；点列表行出 SQL 详情。
- 搜索 / 状态 / 排序 / 分页 / 时间范围过滤生效；上报数据后列表刷新可见。
- 数据源管理：新增、测试连接、启停、立即巡检、连接池视图正常。

## 文件

| 文件 | 说明 |
| --- | --- |
| `backend/main.go` | Sidecar：连接管理 + hub API HTTP 代理 |
| `ui/index.html` | 仪表盘（通过 invoke 读数据，无直接网络访问） |
| `manifest.json` | connection-provider + workbench 声明 |
| `dbx-plugin.toml` / `assets/plugin.svg` | 打包配置与图标 |
| `dev/build.mjs` | 原生平台构建脚本 |
| `dev/e2e.mjs` / `dev/ui-dom.test.mjs` | 端到端与 UI DOM 测试 |
