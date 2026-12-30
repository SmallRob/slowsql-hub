# SlowSQL Hub

独立常驻的慢 SQL **上报 + 主动巡检 + 查询分析**服务。主服务仅用 Python 标准库实现，无外部数据库；一个容器即可运行，采集端或数据库指向它即可。

## 1. 设计目标

- **接收端常驻**：服务进程与任何客户端/插件生命周期解耦，`restart: unless-stopped`，避免因上游断连导致监听消失、采集端只能本地 spool 等待。
- **多入口上报**：同时接受 OTLP/HTTP（`/v1/traces`、`/v1/logs`）和简易 JSON（`/api/ingest`）。
- **主动巡检**（可选）：内置 `db_probe.py` 直接连接 MySQL / SQL Server，从数据库统计视图差分出慢查询，无需在 DB 主机部署 agent，也无需开启文件慢日志。
- **零外部依赖**：数据落 SQLite（WAL），前端为单文件原生 HTML/JS，无 CDN。

## 2. 数据流

```
方式一：OTLP/HTTP 上报
  采集器 → POST /v1/traces + /v1/logs ─┐
方式二：简易 JSON 上报                  │
  任意脚本 → POST /api/ingest ──────────┤
方式三：主动巡检                        ▼
  db_probe.py → MySQL / SQL Server ─▶ slowsql-hub（SQLite WAL + Web UI）
                                       └─ 查询 / 聚合 / 导出 API
```

## 3. 快速部署

```bash
cp .env.example .env        # 按需修改端口/令牌/保留天数
bash deploy-hub.sh build    # 构建镜像 slowsql-hub:latest
bash deploy-hub.sh up
bash deploy-hub.sh health   # /health 自检
```

打开 UI：`http://<主机IP>:8080/`

也可直接使用 compose：

```bash
docker compose -f docker-compose.yml up -d --build
```

构建参数说明：

- 基础镜像默认为官方 `python:3.10-slim`。
- 依赖源默认为 `https://pypi.org/simple`，内网或国内环境可覆盖：
  `docker build --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple -t slowsql-hub:latest .`

### 对接 OTLP 采集端

把采集器的 OTLP endpoint 指向本服务即可（无需额外转发层）：

```
OTEL_EXPORTER_OTLP_ENDPOINT=http://<slowsql-hub主机>:8080
# 若设置了 SLOWSQL_HUB_TOKEN，则同步设置请求头 / 令牌：
OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer <同一令牌>
```

采集端若自带 spool / 重试机制，本服务重启期间的数据会在恢复后自动补发。

## 4. 上报接口

### 4.1 OTLP/HTTP

- `POST /v1/traces` — 每条慢 SQL 作为一个 `kind=CLIENT` span，业务字段在 attributes（`db.statement`、`db.query.fingerprint`、`db.mysql.*`）。
- `POST /v1/logs` — 可选 WARN 日志，落到 `otel_logs` 表。
- 返回 `200 {"partialSuccess":{}}`，与 OTLP 采集器期望一致。
- 令牌：`Authorization: Bearer <token>` 或 `X-OTLP-Token: <token>`。

### 4.2 简易 JSON

`POST /api/ingest`，单条对象或数组。字段（均有默认值，核心是 `statement` + `duration_ms`）：

| 字段 | 说明 | 默认 |
| --- | --- | --- |
| `statement` / `sql` | SQL 文本（必填，否则忽略） | — |
| `duration_ms` | 耗时毫秒 | 由 `query_time_s` 或时间推导 |
| `service` | 服务名 | unknown |
| `db_user` / `user` | 数据库用户 | — |
| `peer` / `client_ip` | 客户端 | — |
| `db_name` | 库名 | — |
| `fingerprint` | 指纹（缺省自动计算） | 自动 |
| `rows_examined` / `rows_sent` | 扫描/发送行 | 0 |
| `status` | ok / error / unset | 关键字自动判定 |
| `ts` | ISO 时间或时间戳 | now |

```bash
curl -X POST http://<host>:8080/api/ingest -H 'Content-Type: application/json' -d \
 '{"service":"demo-mysql","db_user":"app","statement":"SELECT * FROM orders WHERE uid=42","duration_ms":1520,"rows_examined":88000,"peer":"192.0.2.8"}'
```

UI 右上角「上报数据」也可直接试发。

## 5. 查询 API

| 接口 | 说明 | 关键参数 |
| --- | --- | --- |
| `GET /health` | 健康/uptime/记录数/数据源数 | — |
| `GET /api/stats` | 统计卡 + 时序桶 | `range`=1h/24h/7d/30d/all |
| `GET /api/queries` | 慢查询分页列表 | `range,limit,offset,search,fingerprint,user,peer,service,db,status,min_ms,order` |
| `GET /api/top` | 按指纹聚合排行 | `by`=avg/p95/max/count/rows/errors, `limit` |
| `GET /api/dimensions` | user/peer/service/db 分布 Top | `range` |
| `GET /api/query/<id>` | 单条详情（完整 SQL + 全部字段） | — |
| `GET /api/export.csv` | 导出 CSV（同列表过滤条件） | 同 `/api/queries` |
| `GET /api/datasources` | 数据源列表（密码脱敏） | 需令牌（若已配置） |
| `GET /api/pool?ds=<id>` | 连接池水位时序 / 快照 / 告警 | `range` |
| `POST /api/datasources/save` | 新增 / 更新巡检数据源 | JSON |
| `POST /api/datasources/delete` | 删除数据源 | `{"id":1}` |
| `POST /api/datasources/toggle` | 启停数据源 | `{"id":1,"enabled":true}` |
| `POST /api/datasources/test` | 测试连接并返回版本/权限 | JSON |
| `POST /api/datasources/probe` | 立即触发一轮巡检 | `{"id":1}` |
| `POST /api/purge?days=N` | 手动清理过期数据 | `days` |

`range` 也支持显式 `from`/`to`（epoch 秒）。所有写接口在配置 `INGEST_TOKEN` 后需携带令牌。

## 6. 主动巡检（db_probe）

- **MySQL 5.7+/8.x**：`performance_schema.events_statements_summary_by_digest` 差分（主）+ `information_schema.processlist` 实时长查询（辅）。
- **SQL Server 2012+**：`sys.dm_exec_query_stats` DMV 差分（主）+ `sys.dm_exec_requests` 实时长查询/阻塞（辅）。
- 首次采集建立基线并呈现当前慢指纹快照（`mode=initial`），之后按 `interval_sec` 做增量差分（`mode=delta`）。
- 每轮巡检同时采集连接池水位（全局连接数、客户端 IP 分布、活跃/Sleep、水位告警）。
- 驱动 `pymysql` / `pymssql` 懒加载；缺失时仅禁用对应类型巡检，不影响主服务。

## 7. UI 功能

夜景渐变仪表盘：统计卡（总数/平均/P95/P99/Max/错误/指纹/扫描行）、耗时趋势图（柱=条数、线=P95）、指纹热点 Top8、用户/客户端/服务/库维度分布、慢查询列表（搜索/状态/排序/分页）、SQL 详情抽屉、在线上报、CSV 导出。30 秒自动刷新。

## 8. 能力边界与安全说明

- 服务端慢日志拿不到应用 trace 上下文：每条 SQL 独立记录，无法还原业务请求级调用链（需应用侧 OTel 接入，与本方案互补）。
- 解析范围：MySQL 5.7/8.0 文件型慢日志默认格式由外部采集器完成；简易上报与主动巡检不限来源。
- 数据保留默认 30 天，每小时清理；`./data/slowsql.db` 为 SQLite，可直接用 `sqlite3` 等工具查询。
- **部署安全**：服务本身不含用户体系，读接口默认开放。请部署在内网或可信网络，公网暴露时务必配置 `SLOWSQL_HUB_TOKEN` 并前置反向代理鉴权。
- **数据源凭据**：巡检数据源密码存于 SQLite `datasources` 表（API 返回时已脱敏），请妥善保护 `./data` 目录权限。
- 上报的 SQL 文本可能包含业务数据，请在合规范围内使用。

## 9. 文件清单

| 文件 | 说明 |
| --- | --- |
| `slowsql_hub.py` | 服务本体：OTLP 接收、SQLite 存储、查询/聚合 API |
| `db_probe.py` | 主动巡检：MySQL / SQL Server 慢查询差分与连接池水位采集 |
| `web/index.html` | 零依赖单文件 Web UI |
| `Dockerfile` / `docker-compose.yml` | 镜像与独立 compose 项目 |
| `deploy-hub.sh` | 幂等部署/启停/自检脚本 |
| `requirements.txt` | 巡检驱动依赖（懒加载） |
| `.env.example` | 配置样例 |
| `LICENSE` | MIT 许可证 |
