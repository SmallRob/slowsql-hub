#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
slowsql-hub - 独立常驻的慢 SQL 上报、主动巡检与查询分析服务。

设计目标：
  慢 SQL 接收端需要独立于任何客户端或插件生命周期长期运行。采集端一旦断连
  或上游进程退出，监听即消失，采集器只能本地 spool 等待，实时性无法保障。
  本服务以独立容器常驻（restart=unless-stopped），对外提供稳定的 OTLP/HTTP
  与 JSON 上报入口，与采集端完全解耦。

数据来源（两种上报方式并存）：
  1) OTLP/HTTP：兼容任何 OTLP/HTTP 采集器。
     采集器只需把 OTEL_ENDPOINT 指向 http://<hub-host>:<port>，
     上报 POST /v1/traces（span）与 /v1/logs（日志）。
  2) 简易 JSON：POST /api/ingest，单条或数组，字段友好，供脚本/其它语言直接上报。
  3) 主动巡检：内置 db_probe.py 直接连接 MySQL / SQL Server，从数据库统计视图
     拉取并差分慢查询（无需在目标主机部署 agent 或开启文件慢日志）。

存储：SQLite（WAL），宿主机目录挂载持久化。慢 SQL 落在 slow_queries 表，
      通用 OTLP 日志落在 otel_logs 表。按 fingerprint 聚合做 TopN/P95/错误统计。

查询 API：
  GET  /health
  GET  /api/stats?range=24h        统计卡 + 时序桶
  GET  /api/queries?...            分页列表（搜索/指纹/用户/来源/状态/时间/耗时过滤）
  GET  /api/top?by=avg|p95|count|rows&limit=20   指纹聚合排行
  GET  /api/dimensions?range=24h   user/peer/service/db 维度 Top
  GET  /api/query/<id>             单条详情（完整 SQL + 全部属性）
  GET  /api/export.csv?...         CSV 导出（与 /api/queries 同过滤条件）
  POST /v1/traces, /v1/logs        OTLP/JSON 上报
  POST /api/ingest                 简易 JSON 上报
  POST /api/purge?days=30          手动清理过期数据
  GET  /                           Web UI

配置全部走环境变量，见 .env.example。
"""

import ast
import base64
import csv
import io
import json
import math
import os
import re
import signal
import sqlite3
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #

VERSION = "1.3.1"

HTTP_HOST = os.environ.get("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8080"))
DB_PATH = os.environ.get("DB_PATH", "/data/slowsql.db")
RETENTION_DAYS = int(os.environ.get("RETENTION_DAYS", "30"))
INGEST_TOKEN = os.environ.get("INGEST_TOKEN", "").strip()
MAX_SQL_BYTES = int(os.environ.get("MAX_SQL_BYTES", "8000"))
MAX_BODY = int(os.environ.get("MAX_BODY", str(20 * 1024 * 1024)))
STATIC_DIR = os.environ.get("STATIC_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "web"))
TZ_NAME = os.environ.get("TZ", "Asia/Shanghai")

STATUS_MAP = {0: "unset", 1: "ok", 2: "error"}
STATUS_REVERSE = {"unset": 0, "ok": 1, "error": 2}

_SQL_VERB_RE = re.compile(r"^\s*(SELECT|INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP|TRUNCATE|JOIN)\b", re.I)
_TABLE_RE = re.compile(r"(?:FROM|INTO|UPDATE|JOIN|TABLE)\s+`?([A-Za-z0-9_$\.]+)`?", re.I)
_ERROR_PATTERNS = re.compile(r"deadlock|lock wait timeout|connection reset|killed", re.I)


def log(msg):
    print("[%s] %s" % (datetime.now(timezone.utc).isoformat(), msg), file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #

def sql_summary(sql):
    m = _SQL_VERB_RE.search(sql or "")
    verb = m.group(1).upper() if m else "SQL"
    t = _TABLE_RE.search(sql or "")
    return ("%s %s" % (verb, t.group(1))).strip() if t else verb


def sql_fingerprint(sql):
    fp = re.sub(r"'(?:''|[^'])*'", "?", sql or "")   # 字符串字面量
    fp = re.sub(r"\b\d+(?:\.\d+)?\b", "?", fp)        # 数字
    fp = re.sub(r"\s+", " ", fp).strip()
    return fp[:200]


def norm_id(value):
    """OTLP/JSON 中 traceId/spanId 为 base64 字节串；转为便于展示的 hex。"""
    if not value:
        return ""
    if isinstance(value, (list, tuple)):
        try:
            value = bytes(value)
        except Exception:
            value = str(value)
    if isinstance(value, bytes):
        return value.hex()
    text = str(value)
    if re.fullmatch(r"[0-9a-fA-F]{16}|[0-9a-fA-F]{32}", text):
        return text.lower()
    try:
        padded = text + "=" * (-len(text) % 4)
        return base64.b64decode(padded).hex()
    except Exception:
        return text


def flat_attrs(items):
    """OTLP KeyValue 数组 -> 普通 dict（标量）。"""
    out = {}
    if not isinstance(items, list):
        return out
    for entry in items:
        if not isinstance(entry, dict):
            continue
        key = entry.get("key")
        if not key:
            continue
        value = entry.get("value")
        if not isinstance(value, dict):
            out[key] = value
            continue
        for kind in ("stringValue", "intValue", "doubleValue", "boolValue",
                     "arrayValue", "kvlistValue", "bytesValue"):
            if kind in value:
                out[key] = value[kind]
                break
    return out


def to_int(value, default=0):
    try:
        if value is None or value == "":
            return default
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default


def to_float(value, default=0.0):
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def percentile(values, pct):
    """(values 为已排序列表) 线性插值百分位。"""
    if not values:
        return 0.0
    if len(values) == 1:
        return float(values[0])
    k = (len(values) - 1) * (pct / 100.0)
    lo = int(math.floor(k))
    hi = int(math.ceil(k))
    if lo == hi:
        return float(values[lo])
    return values[lo] * (hi - k) + values[hi] * (k - lo)


def parse_range(value, default_seconds=24 * 3600):
    """range=1h|6h|24h|7d|30d|90d|all -> (from_epoch_s, label)。"""
    if not value:
        value = "24h"
    value = value.strip().lower()
    if value in ("all", "0", "*"):
        return 0, "all"
    m = re.fullmatch(r"(\d+)\s*([smhdw])", value)
    if not m:
        return int(time.time()) - default_seconds, "24h"
    n = int(m.group(1))
    unit = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[m.group(2)]
    return int(time.time()) - n * unit, value


# 数据库驱动的连接错误通常是 ("(1045, \"Access denied ...\")") 这种元组字符串，
# 直接透给前端很难读。这里拆出错误码 + 原生消息，再按常见码补一句人话提示。
_CONN_HINTS = {
    1045: "账号或密码不正确；编辑时密码留空会沿用原密码，若改过密码请重新填写",
    1044: "账号没有该库的访问权限",
    1049: "指定的默认库不存在",
    1130: "该账号不允许从当前主机登录",
    2003: "无法建立 TCP 连接：主机/端口不对、防火墙或实例未监听",
    2013: "连接在握手阶段丢失：网络中断、SSL 配置或超时过短",
    3159: "SQL Server 要求加密连接，客户端未启用 TLS",
    18456: "SQL Server 登录失败：账号或密码不正确",
    4060: "SQL Server 无法打开指定数据库",
}


def friendly_conn_error(exc):
    """把驱动异常压成一行可读信息：原生消息 + 常见原因提示。"""
    code = getattr(exc, "code", None)
    if code is not None and getattr(exc, "message", None):
        text = str(exc.message).strip()
    else:
        text = str(exc).strip()
        try:
            parsed = ast.literal_eval(text)
            if isinstance(parsed, tuple) and len(parsed) == 2:
                code, text = int(parsed[0]), str(parsed[1]).strip()
        except (ValueError, SyntaxError):
            m = re.match(r"^\((\d{3,5}),\s*[\"'](.*)[\"']\)$", text, re.S)
            if m:
                code, text = int(m.group(1)), m.group(2).strip()
    hint = _CONN_HINTS.get(code)
    if hint:
        return "%s（%s）" % (text, hint)
    return text


# --------------------------------------------------------------------------- #
# 存储层
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS slow_queries (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ns             INTEGER NOT NULL,
  end_ns            INTEGER NOT NULL,
  duration_ns       INTEGER NOT NULL,
  duration_ms       REAL    NOT NULL,
  service           TEXT,
  environment       TEXT,
  db_system         TEXT,
  server_address    TEXT,
  db_name           TEXT,
  host_name         TEXT,
  name              TEXT,
  statement         TEXT,
  fingerprint       TEXT,
  db_user           TEXT,
  peer              TEXT,
  thread_id         TEXT,
  query_time_s      REAL,
  lock_time_s       REAL,
  rows_sent         INTEGER,
  rows_examined     INTEGER,
  rows_affected     INTEGER,
  status_code       TEXT,
  status_message    TEXT,
  trace_id          TEXT,
  span_id           TEXT,
  received_at_ns    INTEGER,
  source            TEXT,
  raw_attrs         TEXT
);
CREATE INDEX IF NOT EXISTS idx_sq_ts        ON slow_queries(ts_ns);
CREATE INDEX IF NOT EXISTS idx_sq_dur       ON slow_queries(duration_ns);
CREATE INDEX IF NOT EXISTS idx_sq_fp        ON slow_queries(fingerprint);
CREATE INDEX IF NOT EXISTS idx_sq_service   ON slow_queries(service);
CREATE INDEX IF NOT EXISTS idx_sq_status    ON slow_queries(status_code);

CREATE TABLE IF NOT EXISTS otel_logs (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ns             INTEGER NOT NULL,
  severity_text     TEXT,
  service           TEXT,
  body              TEXT,
  trace_id          TEXT,
  span_id           TEXT,
  attributes        TEXT,
  received_at_ns    INTEGER
);
CREATE INDEX IF NOT EXISTS idx_log_ts ON otel_logs(ts_ns);

-- 主动巡检数据源（MySQL / SQL Server），由 db_probe.py 调度采集
CREATE TABLE IF NOT EXISTS datasources (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  name              TEXT NOT NULL UNIQUE,
  db_type           TEXT NOT NULL,              -- mysql | mssql
  host              TEXT NOT NULL,
  port              INTEGER NOT NULL,
  username          TEXT DEFAULT '',
  password          TEXT DEFAULT '',
  database          TEXT DEFAULT '',
  interval_sec      INTEGER DEFAULT 60,
  enabled           INTEGER DEFAULT 1,
  min_ms            REAL DEFAULT 100,
  live_threshold_s REAL DEFAULT 2,
  collect_live      INTEGER DEFAULT 1,
  last_status       TEXT DEFAULT 'never',       -- never | ok | error
  last_error        TEXT DEFAULT '',
  last_probe_at_ns  INTEGER DEFAULT 0,
  last_summary      TEXT DEFAULT '',
  created_at_ns     INTEGER,
  updated_at_ns     INTEGER
);

-- 巡检差分基线：(数据源, 指纹) -> 上一轮累计计数/耗时，用于窗口增量
CREATE TABLE IF NOT EXISTS probe_baseline (
  datasource_id     INTEGER NOT NULL,
  fingerprint       TEXT NOT NULL,
  count             INTEGER DEFAULT 0,
  sum_wait_ns       REAL DEFAULT 0,
  max_wait_ns        REAL DEFAULT 0,
  rows_examined     INTEGER DEFAULT 0,
  rows_sent         INTEGER DEFAULT 0,
  errors            INTEGER DEFAULT 0,
  extra             TEXT DEFAULT '',
  updated_at_ns     INTEGER,
  PRIMARY KEY (datasource_id, fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_pb_ds ON probe_baseline(datasource_id);

-- 连接池水位采样：每轮巡检记录一次全局连接数、活跃/空闲、
-- 按客户端 IP / 账号 / 库的分布，以及慢查询占位与告警。
CREATE TABLE IF NOT EXISTS pool_samples (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  datasource_id         INTEGER NOT NULL,
  ts_ns                 INTEGER NOT NULL,
  threads_connected     INTEGER DEFAULT 0,
  threads_running       INTEGER DEFAULT 0,
  max_connections       INTEGER DEFAULT 0,
  max_used_connections  INTEGER DEFAULT 0,
  connections_total     INTEGER DEFAULT 0,
  threads_created       INTEGER DEFAULT 0,
  aborted_connects      INTEGER DEFAULT 0,
  aborted_clients       INTEGER DEFAULT 0,
  active_count          INTEGER DEFAULT 0,
  sleep_count           INTEGER DEFAULT 0,
  max_idle_s            INTEGER DEFAULT 0,
  hosts_json            TEXT DEFAULT '[]',
  users_json            TEXT DEFAULT '[]',
  dbs_json              TEXT DEFAULT '[]',
  alerts_json           TEXT DEFAULT '[]'
);
CREATE INDEX IF NOT EXISTS idx_pool_ds_ts ON pool_samples(datasource_id, ts_ns);
"""

SLOW_COLUMNS = [
    "id", "ts_ns", "end_ns", "duration_ns", "duration_ms", "service", "environment",
    "db_system", "server_address", "db_name", "host_name", "name", "statement",
    "fingerprint", "db_user", "peer", "thread_id", "query_time_s", "lock_time_s",
    "rows_sent", "rows_examined", "rows_affected", "status_code", "status_message",
    "trace_id", "span_id", "received_at_ns", "source",
]


class Store:
    def __init__(self, path):
        self.path = path
        parent = os.path.dirname(path) or "."
        os.makedirs(parent, exist_ok=True)
        self._local = threading.local()
        conn = self._conn()
        conn.executescript(SCHEMA)
        conn.commit()
        self._purge(conn, RETENTION_DAYS)
        log("db ready: %s (retention=%sd)" % (path, RETENTION_DAYS))

    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    def insert_slow(self, row):
        cols = list(row.keys())
        sql = "INSERT INTO slow_queries (%s) VALUES (%s)" % (
            ",".join(cols), ",".join("?" for _ in cols))
        self._conn().execute(sql, [row[c] for c in cols])

    def insert_log(self, row):
        cols = list(row.keys())
        sql = "INSERT INTO otel_logs (%s) VALUES (%s)" % (
            ",".join(cols), ",".join("?" for _ in cols))
        self._conn().execute(sql, [row[c] for c in cols])

    def _purge(self, conn, days):
        if days <= 0:
            return 0
        cutoff = int((time.time() - days * 86400) * 1_000_000_000)
        before = conn.total_changes
        conn.execute("DELETE FROM slow_queries WHERE ts_ns < ?", (cutoff,))
        conn.execute("DELETE FROM otel_logs WHERE ts_ns < ?", (cutoff,))
        conn.execute("DELETE FROM pool_samples WHERE ts_ns < ?", (cutoff,))
        return conn.total_changes - before

    def purge(self, days):
        return self._purge(self._conn(), days)

    def counts(self):
        conn = self._conn()
        sq = conn.execute("SELECT COUNT(*) FROM slow_queries").fetchone()[0]
        lg = conn.execute("SELECT COUNT(*) FROM otel_logs").fetchone()[0]
        try:
            size = os.path.getsize(self.path)
        except OSError:
            size = 0
        return {"slow_queries": sq, "otel_logs": lg, "db_bytes": size}


# --------------------------------------------------------------------------- #
# 记录归一化
# --------------------------------------------------------------------------- #

def normalize_slow(raw, source="otlp"):
    """把一个扁平属性 dict（或简易上报 dict）变成 slow_queries 行。"""
    statement = str(raw.get("db.statement") or raw.get("statement") or raw.get("sql") or "")[:MAX_SQL_BYTES]
    if not statement:
        return None
    start_ns = to_int(raw.get("start_ns") or raw.get("startTimeUnixNano"))
    end_ns = to_int(raw.get("end_ns") or raw.get("endTimeUnixNano"))
    query_time_s = to_float(raw.get("db.mysql.query_time_s") or raw.get("query_time_s") or raw.get("duration_s"), 0.0)
    if not start_ns and not end_ns:
        ts_s = raw.get("ts") or raw.get("timestamp")
        if ts_s:
            try:
                if isinstance(ts_s, (int, float)) or str(ts_s).isdigit():
                    v = float(ts_s)
                    if v > 1e17:
                        end_ns = int(v)
                    elif v > 1e14:
                        end_ns = int(v * 1000)
                    else:
                        end_ns = int(v * 1_000_000_000)
                else:
                    end_ns = int(datetime.fromisoformat(str(ts_s).replace("Z", "+00:00")).timestamp() * 1_000_000_000)
            except Exception:
                pass
    duration_ms = to_float(raw.get("duration_ms"), 0.0)
    if duration_ms <= 0:
        if end_ns > start_ns > 0:
            duration_ms = (end_ns - start_ns) / 1_000_000.0
        elif query_time_s > 0:
            duration_ms = query_time_s * 1000.0
    if duration_ms <= 0:
        return None
    if not end_ns:
        end_ns = int(time.time() * 1_000_000_000)
    if not start_ns:
        start_ns = end_ns - int(duration_ms * 1_000_000)

    status = raw.get("status_code") or raw.get("status") or "unset"
    if not isinstance(status, str):
        status = STATUS_MAP.get(int(status), "unset")
    status = str(status).lower()
    if status not in STATUS_REVERSE:
        status = "error" if _ERROR_PATTERNS.search(statement) else "unset"
    status_message = str(raw.get("status_message") or raw.get("statusMessage") or "")

    fingerprint = str(raw.get("db.query.fingerprint") or raw.get("fingerprint") or sql_fingerprint(statement))[:200]
    name = str(raw.get("db.query.summary") or raw.get("name") or sql_summary(statement))
    db_user = raw.get("db.user") or raw.get("db_user") or raw.get("user") or ""
    peer = raw.get("network.peer.address") or raw.get("peer") or raw.get("client_ip") or raw.get("host") or ""

    return {
        "ts_ns": start_ns,
        "end_ns": end_ns,
        "duration_ns": int(duration_ms * 1_000_000),
        "duration_ms": duration_ms,
        "service": str(raw.get("service") or raw.get("service.name") or "unknown"),
        "environment": str(raw.get("environment") or "dt"),
        "db_system": str(raw.get("db.system") or "mysql"),
        "server_address": str(raw.get("server.address") or raw.get("server_address") or ""),
        "db_name": str(raw.get("db.name") or raw.get("db_name") or ""),
        "host_name": str(raw.get("host.name") or raw.get("host_name") or ""),
        "name": name[:200],
        "statement": statement,
        "fingerprint": fingerprint,
        "db_user": str(db_user),
        "peer": str(peer),
        "thread_id": str(raw.get("db.mysql.thread_id") or raw.get("thread_id") or ""),
        "query_time_s": to_float(raw.get("db.mysql.query_time_s") or query_time_s),
        "lock_time_s": to_float(raw.get("db.mysql.lock_time_s") or raw.get("lock_time_s")),
        "rows_sent": to_int(raw.get("db.mysql.rows_sent") or raw.get("rows_sent")),
        "rows_examined": to_int(raw.get("db.mysql.rows_examined") or raw.get("rows_examined")),
        "rows_affected": to_int(raw.get("db.mysql.rows_affected") or raw.get("rows_affected")) if (raw.get("db.mysql.rows_affected") is not None or raw.get("rows_affected") is not None) else None,
        "status_code": status,
        "status_message": status_message[:500],
        "trace_id": norm_id(raw.get("traceId") or raw.get("trace_id")),
        "span_id": norm_id(raw.get("spanId") or raw.get("span_id")),
        "received_at_ns": int(time.time() * 1_000_000_000),
        "source": source,
        "raw_attrs": json.dumps(raw, ensure_ascii=False)[:MAX_SQL_BYTES * 2],
    }


def ingest_otlp_traces(store, payload):
    count = 0
    groups = payload.get("resourceSpans") or []
    for group in groups:
        res = flat_attrs((group.get("resource") or {}).get("attributes"))
        for scope in group.get("scopeSpans") or group.get("instrumentationLibrarySpans") or []:
            for span in scope.get("spans") or []:
                attrs = flat_attrs(span.get("attributes"))
                merged = dict(res)
                merged.update(attrs)
                merged["startTimeUnixNano"] = span.get("startTimeUnixNano")
                merged["endTimeUnixNano"] = span.get("endTimeUnixNano")
                merged["traceId"] = span.get("traceId")
                merged["spanId"] = span.get("spanId")
                st = span.get("status") or {}
                merged["status_code"] = st.get("code", 0)
                merged["status_message"] = st.get("message", "")
                merged["name"] = span.get("name", "")
                row = normalize_slow(merged, source="otlp")
                if row:
                    store.insert_slow(row)
                    count += 1
    return count


def ingest_otlp_logs(store, payload):
    count = 0
    groups = payload.get("resourceLogs") or []
    for group in groups:
        res = flat_attrs((group.get("resource") or {}).get("attributes"))
        for scope in group.get("scopeLogs") or group.get("instrumentationLibraryLogs") or []:
            for record in scope.get("logRecords") or []:
                attrs = flat_attrs(record.get("attributes"))
                body = record.get("body") or {}
                row = {
                    "ts_ns": to_int(record.get("timeUnixNano")) or int(time.time() * 1_000_000_000),
                    "severity_text": str(record.get("severityText") or ""),
                    "service": str(res.get("service.name") or "unknown"),
                    "body": str(body.get("stringValue") or json.dumps(body, ensure_ascii=False))[:MAX_SQL_BYTES],
                    "trace_id": norm_id(record.get("traceId")),
                    "span_id": norm_id(record.get("spanId")),
                    "attributes": json.dumps(attrs, ensure_ascii=False)[:MAX_SQL_BYTES],
                    "received_at_ns": int(time.time() * 1_000_000_000),
                }
                store.insert_log(row)
                count += 1
    return count


# --------------------------------------------------------------------------- #
# 查询层
# --------------------------------------------------------------------------- #

def build_where(params):
    clauses = ["1=1"]
    args = []
    from_s, _ = parse_range(params.get("range", ["24h"])[0] if params.get("range") else "24h")
    if params.get("from"):
        try:
            from_s = int(float(params["from"][0]))
        except (TypeError, ValueError):
            pass
    if from_s:
        clauses.append("ts_ns >= ?")
        args.append(int(from_s * 1_000_000_000))
    if params.get("to"):
        try:
            to_s = int(float(params["to"][0]))
            clauses.append("ts_ns <= ?")
            args.append(int(to_s * 1_000_000_000))
        except (TypeError, ValueError):
            pass
    for key, column in (("search", None), ("fingerprint", "fingerprint"),
                        ("user", "db_user"), ("peer", "peer"),
                        ("service", "service"), ("db", "db_name"),
                        ("status", "status_code"), ("source", "source")):
        vals = params.get(key)
        if not vals or not vals[0]:
            continue
        v = vals[0]
        if key == "search":
            clauses.append("(statement LIKE ? OR name LIKE ? OR fingerprint LIKE ? OR trace_id LIKE ?)")
            args.extend(["%" + v + "%"] * 4)
        else:
            clauses.append(column + " = ?")
            args.append(v)
    # 来源前缀分组，例如 source_prefix=dbprobe-mysql 命中 dbprobe-mysql 与 dbprobe-mysql-live
    if params.get("source_prefix") and params["source_prefix"][0]:
        clauses.append("source LIKE ?")
        args.append(params["source_prefix"][0] + "%")
    if params.get("min_ms"):
        try:
            clauses.append("duration_ms >= ?")
            args.append(float(params["min_ms"][0]))
        except (TypeError, ValueError):
            pass
    return " AND ".join(clauses), args


def query_rows(store, params):
    where, args = build_where(params)
    order = (params.get("order") or ["duration_ms"])[0]
    order_map = {
        "duration": "duration_ms DESC", "duration_ms": "duration_ms DESC",
        "ts": "ts_ns DESC", "time": "ts_ns DESC",
        "rows": "rows_examined DESC", "rows_examined": "rows_examined DESC",
        "name": "name ASC",
    }
    order_sql = order_map.get(order, "duration_ms DESC")
    limit = min(max(to_int((params.get("limit") or ["50"])[0], 50), 1), 1000)
    offset = max(to_int((params.get("offset") or ["0"])[0], 0), 0)
    conn = store._conn()
    total = conn.execute("SELECT COUNT(*) FROM slow_queries WHERE " + where, args).fetchone()[0]
    rows = conn.execute(
        "SELECT %s FROM slow_queries WHERE %s ORDER BY %s LIMIT ? OFFSET ?" % (
            ",".join(SLOW_COLUMNS), where, order_sql),
        args + [limit, offset]).fetchall()
    return total, [dict(r) for r in rows]


def query_stats(store, params):
    where, args = build_where(params)
    conn = store._conn()
    row = conn.execute(
        "SELECT COUNT(*) n, AVG(duration_ms) avg_ms, MAX(duration_ms) max_ms, "
        "SUM(duration_ms) sum_ms, SUM(CASE WHEN status_code='error' THEN 1 ELSE 0 END) errors, "
        "COUNT(DISTINCT fingerprint) fps, SUM(rows_examined) rows_examined "
        "FROM slow_queries WHERE " + where, args).fetchone()
    durations = [r[0] for r in conn.execute(
        "SELECT duration_ms FROM slow_queries WHERE " + where + " ORDER BY duration_ms", args)]
    from_s, label = parse_range((params.get("range") or ["24h"])[0])
    buckets = 24
    span = max(int(time.time()) - from_s, 1)
    width = span / float(buckets) if from_s else 3600.0
    now = int(time.time())
    series = []
    if from_s:
        for i in range(buckets):
            lo = now - span + i * width
            hi = lo + width
            series.append({
                "t": int(lo),
                "label": datetime.fromtimestamp(lo).strftime("%H:%M"),
                "count": 0, "avg_ms": 0.0, "p95_ms": 0.0,
            })
        for ts, dur in conn.execute(
                "SELECT ts_ns, duration_ms FROM slow_queries WHERE " + where, args):
            idx = int((ts / 1_000_000_000.0 - (now - span)) / width)
            if 0 <= idx < buckets:
                b = series[idx]
                b["count"] += 1
                b["avg_ms"] = (b["avg_ms"] * (b["count"] - 1) + dur) / b["count"]
    else:
        by_day = {}
        for ts, dur in conn.execute(
                "SELECT ts_ns, duration_ms FROM slow_queries WHERE " + where, args):
            day = datetime.fromtimestamp(ts / 1_000_000_000.0).strftime("%m-%d")
            by_day.setdefault(day, []).append(dur)
        for day in sorted(by_day)[-30:]:
            vals = sorted(by_day[day])
            series.append({"t": day, "label": day, "count": len(vals),
                           "avg_ms": sum(vals) / len(vals),
                           "p95_ms": percentile(vals, 95)})

    return {
        "range": label,
        "total": row["n"] or 0,
        "avg_ms": round(row["avg_ms"] or 0, 2),
        "p50_ms": round(percentile(durations, 50), 2),
        "p95_ms": round(percentile(durations, 95), 2),
        "p99_ms": round(percentile(durations, 99), 2),
        "max_ms": round(row["max_ms"] or 0, 2),
        "sum_ms": round(row["sum_ms"] or 0, 2),
        "errors": row["errors"] or 0,
        "fingerprints": row["fps"] or 0,
        "rows_examined": row["rows_examined"] or 0,
        "series": series,
    }


def query_top(store, params):
    where, args = build_where(params)
    by = (params.get("by") or ["avg"])[0]
    limit = min(max(to_int((params.get("limit") or ["20"])[0], 20), 1), 200)
    conn = store._conn()
    grouped = {}
    for row in conn.execute(
            "SELECT fingerprint, name, duration_ms, rows_examined, status_code, statement "
            "FROM slow_queries WHERE " + where, args):
        fp = row["fingerprint"] or "(no fingerprint)"
        g = grouped.setdefault(fp, {
            "fingerprint": fp, "name": row["name"], "count": 0,
            "durations": [], "rows_examined": 0, "errors": 0, "sample": row["statement"],
        })
        g["count"] += 1
        g["durations"].append(row["duration_ms"])
        g["rows_examined"] += row["rows_examined"] or 0
        if row["status_code"] == "error":
            g["errors"] += 1
    out = []
    for g in grouped.values():
        ds = sorted(g["durations"])
        out.append({
            "fingerprint": g["fingerprint"], "name": g["name"], "count": g["count"],
            "avg_ms": round(sum(ds) / len(ds), 2), "p95_ms": round(percentile(ds, 95), 2),
            "max_ms": round(ds[-1], 2), "rows_examined": g["rows_examined"],
            "errors": g["errors"], "sample": (g["sample"] or "")[:300],
        })
    key = {"avg": "avg_ms", "p95": "p95_ms", "max": "max_ms",
           "count": "count", "rows": "rows_examined", "errors": "errors"}.get(by, "avg_ms")
    out.sort(key=lambda x: x[key], reverse=True)
    return out[:limit]


def query_dimensions(store, params):
    where, args = build_where(params)
    conn = store._conn()
    out = {}
    for label, column in (("users", "db_user"), ("peers", "peer"),
                          ("services", "service"), ("databases", "db_name")):
        rows = conn.execute(
            "SELECT %s k, COUNT(*) c FROM slow_queries WHERE %s AND %s <> '' "
            "GROUP BY %s ORDER BY c DESC LIMIT 8" % (column, where, column, column), args)
        out[label] = [{"value": r["k"], "count": r["c"]} for r in rows]
    return out


# --------------------------------------------------------------------------- #
# HTTP 服务
# --------------------------------------------------------------------------- #

STORE = None
STARTED_AT = time.time()
PURGE_THREAD_STOP = threading.Event()


class Handler(BaseHTTPRequestHandler):
    server_version = "slowsql-hub/" + VERSION

    def log_message(self, fmt, *args):
        log("%s - %s" % (self.address_string(), fmt % args))

    def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-OTLP-Token")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, code, obj):
        self._send(code, obj)

    def _authorized(self):
        if not INGEST_TOKEN:
            return True
        token = self.headers.get("X-OTLP-Token") or self.headers.get("Authorization", "")
        if token.startswith("Bearer "):
            token = token[7:]
        return token.strip() == INGEST_TOKEN

    def _body(self):
        length = to_int(self.headers.get("Content-Length"), 0)
        if length <= 0 or length > MAX_BODY:
            return None
        return self.rfile.read(length)

    def do_OPTIONS(self):
        self._send(204, b"")

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        params = urllib.parse.parse_qs(parsed.query)
        try:
            if path == "/health":
                counts = STORE.counts()
                ds_count = 0
                ds_ok = 0
                try:
                    import db_probe
                    ds_list = db_probe.list_datasources(STORE, mask=True)
                    ds_count = len(ds_list)
                    ds_ok = sum(1 for d in ds_list if d.get("last_status") == "ok")
                except Exception:
                    pass
                self._json(200, {
                    "status": "ok", "service": "slowsql-hub", "version": VERSION,
                    "uptime_s": int(time.time() - STARTED_AT),
                    "listen": "%s:%d" % (HTTP_HOST, HTTP_PORT),
                    "retention_days": RETENTION_DAYS,
                    "auth_required": bool(INGEST_TOKEN),
                    "counts": counts,
                    "datasources": {"total": ds_count, "ok": ds_ok},
                    "endpoints": ["/v1/traces", "/v1/logs", "/api/ingest",
                                  "/api/stats", "/api/queries", "/api/top", "/api/dimensions",
                                  "/api/datasources", "/api/pool"],
                })
                return
            if path in ("/", "/index.html"):
                self._serve_ui()
                return
            if path == "/api/stats":
                self._json(200, query_stats(STORE, params))
                return
            if path == "/api/queries":
                total, rows = query_rows(STORE, params)
                self._json(200, {"total": total, "count": len(rows), "queries": rows})
                return
            if path == "/api/top":
                self._json(200, {"top": query_top(STORE, params)})
                return
            if path == "/api/dimensions":
                self._json(200, query_dimensions(STORE, params))
                return
            if path.startswith("/api/query/"):
                rid = to_int(path.rsplit("/", 1)[-1], 0)
                row = STORE._conn().execute(
                    "SELECT * FROM slow_queries WHERE id = ?", (rid,)).fetchone()
                if not row:
                    self._json(404, {"error": "not found"})
                    return
                self._json(200, dict(row))
                return
            if path == "/api/export.csv":
                _, rows = query_rows(STORE, dict(params, limit=["10000"]))
                out = io.StringIO()
                fields = SLOW_COLUMNS
                writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore")
                writer.writeheader()
                for r in rows:
                    writer.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in fields})
                self._send(200, out.getvalue(), ctype="text/csv; charset=utf-8",
                           extra={"Content-Disposition": 'attachment; filename="slowsql.csv"'})
                return
            if path == "/api/datasources":
                if not self._authorized():
                    self._json(401, {"code": 16, "message": "unauthenticated"})
                    return
                import db_probe
                self._json(200, {"datasources": db_probe.list_datasources(STORE, mask=True)})
                return
            if path == "/api/pool":
                import db_probe
                ds_id = to_int((params.get("ds") or params.get("datasource") or ["0"])[0], 0)
                if not ds_id:
                    self._json(400, {"error": "ds (datasource id) is required"})
                    return
                self._json(200, db_probe.query_pool(STORE, ds_id, params))
                return
            if path == "/api/config":
                self._json(200, {"retention_days": RETENTION_DAYS,
                                 "auth_required": bool(INGEST_TOKEN),
                                 "max_sql_bytes": MAX_SQL_BYTES,
                                 "version": VERSION})
                return
            self._json(404, {"error": "not found", "path": path})
        except Exception as exc:  # noqa: BLE001
            log("GET %s failed: %r" % (path, exc))
            self._json(500, {"error": str(exc)})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        params = urllib.parse.parse_qs(parsed.query)
        if path in ("/v1/traces", "/v1/logs", "/api/ingest",
                    "/api/datasources/save", "/api/datasources/delete",
                    "/api/datasources/test", "/api/datasources/probe",
                    "/api/datasources/toggle") and not self._authorized():
            self._json(401, {"code": 16, "message": "unauthenticated"})
            return
        try:
            raw = self._body()
            if raw is None:
                self._json(400, {"error": "empty or oversized body"})
                return
            payload = json.loads(raw.decode("utf-8", errors="replace"))
            if path == "/v1/traces":
                n = ingest_otlp_traces(STORE, payload)
                log("ingested %d spans via /v1/traces" % n)
                self._json(200, {"partialSuccess": {}})
            elif path == "/v1/logs":
                n = ingest_otlp_logs(STORE, payload)
                log("ingested %d logs via /v1/logs" % n)
                self._json(200, {"partialSuccess": {}})
            elif path == "/api/ingest":
                items = payload if isinstance(payload, list) else [payload]
                n = 0
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    row = normalize_slow(item, source="api")
                    if row:
                        STORE.insert_slow(row)
                        n += 1
                log("ingested %d records via /api/ingest" % n)
                self._json(200, {"accepted": n, "total": len(items)})
            elif path == "/api/purge":
                days = to_int((params.get("days") or [str(RETENTION_DAYS)])[0], RETENTION_DAYS)
                removed = STORE.purge(days)
                self._json(200, {"removed": removed, "days": days})
            elif path == "/api/datasources/save":
                import db_probe
                ds_id = db_probe.save_datasource(STORE, payload)
                log("datasource saved id=%s name=%s" % (ds_id, payload.get("name")))
                self._json(200, {"ok": True, "id": ds_id})
            elif path == "/api/datasources/delete":
                import db_probe
                self._json(200, db_probe.delete_datasource(STORE, payload.get("id")))
            elif path == "/api/datasources/toggle":
                import db_probe
                self._json(200, db_probe.set_enabled(
                    STORE, payload.get("id"), payload.get("enabled")))
            elif path == "/api/datasources/test":
                import db_probe
                try:
                    self._json(200, db_probe.test_datasource(STORE, payload))
                except Exception as exc:  # noqa: BLE001
                    # 连接类错误不该走 500：返回 400 + 可读原因，前端直接展示
                    self._json(400, {"error": friendly_conn_error(exc)})
            elif path == "/api/datasources/probe":
                import db_probe
                ds = db_probe.get_datasource(STORE, payload.get("id"))
                if not ds:
                    self._json(404, {"error": "datasource not found"})
                    return
                summary = db_probe.probe_once(STORE, ds, manual=True)
                self._json(200, {"ok": True, "summary": summary})
            else:
                self._json(404, {"error": "not found", "path": path})
        except Exception as exc:  # noqa: BLE001
            log("POST %s failed: %r" % (path, exc))
            self._json(500, {"error": str(exc)})

    def _serve_ui(self):
        index = os.path.join(STATIC_DIR, "index.html")
        try:
            with open(index, "rb") as f:
                body = f.read()
            self._send(200, body, ctype="text/html; charset=utf-8",
                       extra={"Cache-Control": "no-cache"})
        except OSError:
            self._send(200, "<h1>slowsql-hub</h1><p>web/index.html missing</p>",
                       ctype="text/html; charset=utf-8")


def purge_loop():
    while not PURGE_THREAD_STOP.wait(3600):
        try:
            removed = STORE.purge(RETENTION_DAYS)
            if removed:
                log("retention purge removed %d rows" % removed)
        except Exception as exc:  # noqa: BLE001
            log("retention purge failed: %r" % exc)


def main():
    global STORE
    STORE = Store(DB_PATH)
    t = threading.Thread(target=purge_loop, daemon=True)
    t.start()
    # 主动数据库巡检（MySQL / SQL Server）。驱动缺失或初始化失败不影响 hub 主服务。
    try:
        import db_probe
        db_probe.start(STORE)
    except Exception as exc:  # noqa: BLE001
        log("db_probe disabled: %r" % exc)
    server = ThreadingHTTPServer((HTTP_HOST, HTTP_PORT), Handler)
    server.daemon_threads = True

    def stop(signum, frame):  # noqa: ANN001
        log("signal %d, shutting down" % signum)
        PURGE_THREAD_STOP.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log("slowsql-hub listening on http://%s:%d (UI at /, OTLP at /v1/traces)" % (HTTP_HOST, HTTP_PORT))
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
        log("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
