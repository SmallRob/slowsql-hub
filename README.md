# SlowSQL Hub

慢 SQL **上报 + 主动巡检 + 查询分析**一体化项目，包含两个组件：

| 目录 | 组件 | 说明 |
| --- | --- | --- |
| [`hub/`](hub/README.md) | 常驻服务 | Python 标准库 + SQLite：OTLP/JSON 接收、MySQL / SQL Server 主动巡检、查询/聚合/导出 API、自带 Web 仪表盘 |
| [`plugin-dbx/`](plugin-dbx/README.md) | DBX 插件 | Go Sidecar + 工作台 UI：在 DBX 内只读代理访问 `hub` 的 REST API，不新增对外入口 |

## 架构

```
OTLP 采集器 / 脚本 ──▶ hub（独立容器，常驻，SQLite）
                              │ REST API /api/*
DBX 工作台 UI（沙箱）── invoke ──▶ plugin-dbx Sidecar ──┘ HTTP 代理（同机/同网）
```

`hub` 可独立运行；`plugin-dbx` 依赖运行中的 `hub`，只负责 DBX 内的展示、上报与数据源管理。

## 快速开始

先启动 hub：

```bash
cd hub
cp .env.example .env
bash deploy-hub.sh build
bash deploy-hub.sh up
bash deploy-hub.sh health
```

打开 `http://<主机IP>:8080/` 访问内置仪表盘。

需要 DBX 集成时，再构建插件：

```bash
cd plugin-dbx
npm run build       # 需要 Go 1.25+
npm run package     # 需要 dbx-plugin CLI
```

插件连接配置指向运行中的 hub（默认 `127.0.0.1:8080`）。详情见各目录 README。

## 安全提示

- hub 读接口默认开放，请部署在内网或可信网络；公网暴露时务必配置 `SLOWSQL_HUB_TOKEN` 并前置反向代理鉴权。
- 巡检数据源密码存于 hub 的 SQLite（API 返回时已脱敏），请保护 `data/` 目录权限。
- 不要提交 `.env`、`data/`、`dist/`、签名私钥等本地产物。

## License

[MIT](LICENSE)
