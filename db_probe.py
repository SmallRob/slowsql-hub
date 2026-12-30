#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
db_probe - slowsql-hub 内置的主动数据库巡检器。

为什么需要它
------------
仅依赖文件慢日志时，要求 DB 主机开启 slow_query_log、挂载日志目录、额外
部署采集器，且只能采到“启动后新产生”的日志。容器化、多环境平台上落地
成本高，容易长期采不到真实数据。

本模块让 hub 直接用数据库协议连入被监控库，从数据库自带的聚合统计视图拉取
数据，差分后把窗口内慢查询写入 slow_queries，无需在 DB 主机部署 agent、
无需开启文件慢日志：

  * MySQL 5.7+/8.x：
      - performance_schema.events_statements_summary_by_digest 差分（主）
      - information_schema.processlist 实时长查询（辅，去重）
  * SQL Server 2012+：
      - sys.dm_exec_query_stats + sys.dm_exec_sql_text 差分（主）
      - sys.dm_exec_requests 实时长查询 / 阻塞（辅，去重）

首次采集会把当前累计统计里的慢指纹作为“初始快照”立即入库（mode=initial），
之后每轮按 interval 做增量差分（mode=delta）。

数据源与基线都存在 hub 的 SQLite 中（datasources / probe_baseline 表）。
驱动 pymysql / pymssql 懒加载：缺失时只影响对应类型，不影响 hub 主服务。
"""

from __future__ import annotations

import json
import re
import threading
import time
import traceback

# --------------------------------------------------------------------------- #
# 小工具（自包含，避免与 slowsql_hub 循环导入）
# --------------------------------------------------------------------------- #

_SQL_VERB_RE = re.compile(r"^\s*(SELECT|INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP|TRUNCATE|JOIN)\b", re.I)
_TABLE_RE = re.compile(r"(?:FROM|INTO|UPDATE|JOIN|TABLE)\s+`?([A-Za-z0-9_$\.]+)`?", re.I)


def log(msg):
    try:
        import slowsql_hub as H
        H.log("[db_probe] " + msg)
    except Exception:
        print("[db_probe] " + str(msg), flush=True)


def sql_fingerprint(sql):
    fp = re.sub(r"'(?:''|[^'])*'", "?", sql or "")
    fp = re.sub(r"\b\d+(?:\.\d+)?\b", "?", fp)
    fp = re.sub(r"\s+", " ", fp).strip()
    return fp[:200]


def sql_summary(sql):
    m = _SQL_VERB_RE.search(sql or "")
    verb = m.group(1).upper() if m else "SQL"
    t = _TABLE_RE.search(sql or "")
    return ("%s %s" % (verb, t.group(1))).strip() if t else verb


def _to_int(v, default=0):
    try:
        if v is None or v == "":
            return default
        return int(v)
    except (TypeError, ValueError):
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return default


def _to_float(v, default=0.0):
    try:
        if v is None or v == "":
            return default
        return float(v)
    except (TypeError, ValueError):
        return default


def _hex(v):
    if v is None:
        return ""
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    return str(v)


# --------------------------------------------------------------------------- #
# 数据源 CRUD
# --------------------------------------------------------------------------- #

DS_FIELDS = [
    "name", "db_type", "host", "port", "username", "password", "database",
    "interval_sec", "enabled", "min_ms", "live_threshold_s", "collect_live",
]


def list_datasources(store, mask=True):
    rows = store._conn().execute(
        "SELECT * FROM datasources ORDER BY id").fetchall()
    out = []
    for r in rows:
        d = dict(r)
        if mask:
            d["has_password"] = bool(d.get("password"))
            d["password"] = ""
        out.append(d)
    return out


def get_datasource(store, ds_id):
    r = store._conn().execute(
        "SELECT * FROM datasources WHERE id=?", (_to_int(ds_id),)).fetchone()
    return dict(r) if r else None


def _normalize_ds(data, existing=None):
    """把前端/API 入参规整成可落库的 dict；existing 用于更新时保留空密码。"""
    existing = existing or {}
    name = str(data.get("name") or existing.get("name") or "").strip()
    db_type = str(data.get("db_type") or existing.get("db_type") or "").strip().lower()
    host = str(data.get("host") or existing.get("host") or "").strip()
    if not name:
        raise ValueError("数据源名称不能为空")
    if db_type not in ("mysql", "mssql"):
        raise ValueError("db_type 必须是 mysql 或 mssql")
    if not host:
        raise ValueError("主机地址不能为空")

    default_port = 3306 if db_type == "mysql" else 1433
    port = _to_int(data.get("port") or existing.get("port"), default_port)
    if not (1 <= port <= 65535):
        port = default_port

    password = data.get("password", None)
    if password is None or password == "":
        password = existing.get("password", "")  # 编辑时留空 = 不修改
    username = str(data.get("username", existing.get("username", "")) or "")
    database = str(data.get("database", existing.get("database", "")) or "")

    interval = _to_int(data.get("interval_sec", existing.get("interval_sec", 60)), 60)
    interval = max(10, min(3600, interval))
    min_ms = _to_float(data.get("min_ms", existing.get("min_ms", 100)), 100.0)
    min_ms = max(1.0, min(600000.0, min_ms))
    live_s = _to_float(data.get("live_threshold_s", existing.get("live_threshold_s", 2)), 2.0)
    live_s = max(0.5, min(3600.0, live_s))
    enabled = 1 if _to_int(data.get("enabled", existing.get("enabled", 1)), 1) else 0
    collect_live = 1 if _to_int(data.get("collect_live", existing.get("collect_live", 1)), 1) else 0

    return {
        "name": name, "db_type": db_type, "host": host, "port": port,
        "username": username, "password": password or "", "database": database,
        "interval_sec": interval, "enabled": enabled, "min_ms": min_ms,
        "live_threshold_s": live_s, "collect_live": collect_live,
    }


def save_datasource(store, data):
    conn = store._conn()
    now_ns = int(time.time() * 1_000_000_000)
    ds_id = data.get("id")
    if ds_id:
        old = get_datasource(store, ds_id)
        if not old:
            raise ValueError("数据源不存在: %s" % ds_id)
        ds = _normalize_ds(data, old)
        conn.execute(
            "UPDATE datasources SET name=?,db_type=?,host=?,port=?,username=?,password=?,"
            "database=?,interval_sec=?,enabled=?,min_ms=?,live_threshold_s=?,collect_live=?,"
            "updated_at_ns=? WHERE id=?",
            (ds["name"], ds["db_type"], ds["host"], ds["port"], ds["username"],
             ds["password"], ds["database"], ds["interval_sec"], ds["enabled"],
             ds["min_ms"], ds["live_threshold_s"], ds["collect_live"], now_ns,
             _to_int(ds_id)))
        return _to_int(ds_id)
    ds = _normalize_ds(data, None)
    # 名称唯一
    dup = conn.execute("SELECT id FROM datasources WHERE name=?", (ds["name"],)).fetchone()
    if dup:
        raise ValueError("已存在同名数据源：%s" % ds["name"])
    cur = conn.execute(
        "INSERT INTO datasources(name,db_type,host,port,username,password,database,"
        "interval_sec,enabled,min_ms,live_threshold_s,collect_live,last_status,"
        "last_error,last_probe_at_ns,last_summary,created_at_ns,updated_at_ns) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?, 'never','',0,'',?,?)",
        (ds["name"], ds["db_type"], ds["host"], ds["port"], ds["username"],
         ds["password"], ds["database"], ds["interval_sec"], ds["enabled"],
         ds["min_ms"], ds["live_threshold_s"], ds["collect_live"], now_ns, now_ns))
    return cur.lastrowid


def delete_datasource(store, ds_id):
    conn = store._conn()
    ds_id = _to_int(ds_id)
    conn.execute("DELETE FROM datasources WHERE id=?", (ds_id,))
    conn.execute("DELETE FROM probe_baseline WHERE datasource_id=?", (ds_id,))
    _LIVE_SEEN.pop(ds_id, None)
    return {"deleted": ds_id}


def set_enabled(store, ds_id, enabled):
    conn = store._conn()
    conn.execute("UPDATE datasources SET enabled=?, updated_at_ns=? WHERE id=?",
                (1 if enabled else 0, int(time.time() * 1_000_000_000), _to_int(ds_id)))
    return {"id": _to_int(ds_id), "enabled": 1 if enabled else 0}


# --------------------------------------------------------------------------- #
# 连接
# --------------------------------------------------------------------------- #

class DbConnError(RuntimeError):
    """带原生错误码的连接异常。

    驱动抛的 (1045, "Access denied ...") 元组字符串直接透到界面既难读、也无法
    按码给建议；这里把 code 和 message 分开存，由 hub 统一转成人话。
    """

    def __init__(self, code, message, detail=""):
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail or message


def _native_code(exc):
    """取出 MySQL/SQL Server 连接错误的 (code, message)。"""
    args = getattr(exc, "args", ())
    if len(args) >= 2 and isinstance(args[0], int):
        return int(args[0]), str(args[1])
    text = str(exc)
    m = re.match(r"^\((\d{3,5}),\s*[\"'](.*)[\"']\)\s*$", text, re.S)
    if m:
        return int(m.group(1)), m.group(2)
    return None, text


def _connect_mysql(ds):
    import pymysql  # 懒加载
    kw = dict(
        host=ds["host"], port=int(ds["port"]),
        user=ds.get("username") or None, password=ds.get("password") or "",
        database=ds.get("database") or None, charset="utf8mb4",
        connect_timeout=8, read_timeout=25, write_timeout=25, autocommit=True,
    )
    try:
        return pymysql.connect(**kw)
    except Exception as e1:
        # 部分 MySQL 8.4 在非 SSL 下用 caching_sha2_password，需要 cryptography 做 RSA 交换；
        # 显式关闭 SSL 再试一次（内网可信网络）。
        try:
            kw["ssl_disabled"] = True
            return pymysql.connect(**kw)
        except Exception as e2:
            code, msg = _native_code(e2)
            raise DbConnError(code, msg, "首次尝试：%s；禁用 SSL 重试：%s" % (e1, e2))


def _connect_mssql(ds):
    import pymssql  # 懒加载，manylinux wheel 自带 FreeTDS
    try:
        return pymssql.connect(
            server=ds["host"], port=int(ds["port"]),
            user=ds.get("username") or None, password=ds.get("password") or "",
            database=ds.get("database") or None, tds_version="7.4",
            login_timeout=8, timeout=25, charset="UTF-8",
        )
    except Exception as e:
        code, msg = _native_code(e)
        raise DbConnError(code, msg, str(e))


def connect(ds):
    if ds["db_type"] == "mysql":
        return _connect_mysql(ds)
    return _connect_mssql(ds)


def test_datasource(store, data):
    """测试连接并返回版本 / 权限 / 可采集性。

    data 可能是完整表单（新增/编辑），也可能只有 id。编辑表单里密码框留空表示
    “不修改原密码”，所以必须先取回已保存记录做兜底，否则会拿空密码去连、
    直接 1045 Access denied。
    """
    existing = None
    if data.get("id"):
        existing = get_datasource(store, data["id"])
        if not existing:
            raise ValueError("数据源不存在: %s" % data["id"])
    ds = _normalize_ds(data, existing)
    conn = connect(ds)
    try:
        cur = conn.cursor()
        if ds["db_type"] == "mysql":
            cur.execute("SELECT VERSION()")
            version = cur.fetchone()[0]
            cur.execute("SELECT CURRENT_USER(), @@hostname")
            cu, host = cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM performance_schema.events_statements_summary_by_digest")
            digests = cur.fetchone()[0]
            cur.execute("SHOW VARIABLES LIKE 'performance_schema'")
            ps_on = cur.fetchone()[1]
            return {
                "ok": True, "db_type": "mysql", "version": version,
                "current_user": cu, "server_host": host,
                "performance_schema": ps_on, "digest_rows": int(digests or 0),
                "message": "连接成功，performance_schema 可采集"
                           + ("" if str(ps_on).upper() == "ON" else "（注意：performance_schema 未开启）"),
            }
        cur.execute("SELECT @@VERSION")
        version = (cur.fetchone()[0] or "").splitlines()[0]
        cur.execute("SELECT HAS_PERMS_BY_NAME(NULL,NULL,'VIEW SERVER STATE')")
        can_vss = int(cur.fetchone()[0] or 0)
        cur.execute("SELECT COUNT(*) FROM sys.dm_exec_query_stats")
        qs_rows = int(cur.fetchone()[0] or 0)
        cur.execute("SELECT COUNT(*) FROM sys.dm_exec_requests")
        req_rows = int(cur.fetchone()[0] or 0)
        return {
            "ok": True, "db_type": "mssql", "version": version,
            "can_view_server_state": bool(can_vss),
            "query_stats_rows": qs_rows, "request_rows": req_rows,
            "message": ("连接成功，DMV 可采集" if can_vss
                        else "连接成功，但账号缺少 VIEW SERVER STATE 权限，无法读取慢查询 DMV"),
        }
    finally:
        try:
            conn.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- #
# 入库辅助
# --------------------------------------------------------------------------- #

def _emit(store, ds, *, duration_ms, statement, fingerprint, name, db_name,
          db_user, peer, thread_id, rows_examined, rows_sent, status_code,
          source, raw, query_time_s=None, lock_time_s=None, ts_ns=None):
    now_ns = int(time.time() * 1_000_000_000)
    ts_ns = ts_ns or now_ns
    duration_ms = max(0.0, _to_float(duration_ms))
    statement = statement or ""
    row = {
        "ts_ns": ts_ns,
        "end_ns": ts_ns,
        "duration_ns": int(duration_ms * 1_000_000),
        "duration_ms": round(duration_ms, 3),
        "service": ds["name"],
        "environment": "probe",
        "db_system": ds["db_type"],
        "server_address": "%s:%s" % (ds["host"], ds["port"]),
        "db_name": db_name or "",
        "host_name": ds["host"],
        "name": (name or sql_summary(statement))[:200],
        "statement": statement[:8000],
        "fingerprint": (fingerprint or sql_fingerprint(statement))[:200],
        "db_user": db_user or ds.get("username") or "",
        "peer": peer or "",
        "thread_id": str(thread_id or ""),
        "query_time_s": query_time_s,
        "lock_time_s": lock_time_s,
        "rows_sent": _to_int(rows_sent) if rows_sent is not None else None,
        "rows_examined": _to_int(rows_examined) if rows_examined is not None else None,
        "rows_affected": None,
        "status_code": status_code or "unset",
        "status_message": "",
        "trace_id": "",
        "span_id": "",
        "received_at_ns": now_ns,
        "source": source,
        "raw_attrs": json.dumps(raw or {}, ensure_ascii=False)[:16000],
    }
    store.insert_slow(row)
    return row


# --------------------------------------------------------------------------- #
# 基线（差分状态）
# --------------------------------------------------------------------------- #

def _get_baselines(store, ds_id):
    rows = store._conn().execute(
        "SELECT fingerprint,count,sum_wait_ns,max_wait_ns,rows_examined,rows_sent,errors "
        "FROM probe_baseline WHERE datasource_id=?", (_to_int(ds_id),)).fetchall()
    return {r["fingerprint"]: dict(r) for r in rows}


def _upsert_baseline(store, ds_id, fp, count, sum_wait_ns, max_wait_ns,
                      rows_examined, rows_sent, errors, extra=""):
    store._conn().execute(
        "INSERT INTO probe_baseline(datasource_id,fingerprint,count,sum_wait_ns,max_wait_ns,"
        "rows_examined,rows_sent,errors,extra,updated_at_ns) VALUES(?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(datasource_id,fingerprint) DO UPDATE SET count=excluded.count,"
        "sum_wait_ns=excluded.sum_wait_ns,max_wait_ns=excluded.max_wait_ns,"
        "rows_examined=excluded.rows_examined,rows_sent=excluded.rows_sent,errors=excluded.errors,"
        "extra=excluded.extra,updated_at_ns=excluded.updated_at_ns",
        (_to_int(ds_id), fp, _to_int(count), _to_float(sum_wait_ns), _to_float(max_wait_ns),
         _to_int(rows_examined), _to_int(rows_sent), _to_int(errors), extra[:2000],
         int(time.time() * 1_000_000_000)))


def _set_status(store, ds_id, status, error, summary):
    store._conn().execute(
        "UPDATE datasources SET last_status=?,last_error=?,last_probe_at_ns=?,"
        "last_summary=?,updated_at_ns=? WHERE id=?",
        (status, (error or "")[:1000], int(time.time() * 1_000_000_000),
         json.dumps(summary or {}, ensure_ascii=False)[:2000],
         int(time.time() * 1_000_000_000), _to_int(ds_id)))


# 实时长查询去重：{ds_id: {(db_type, thread_key): first_seen_ts}}
_LIVE_SEEN = {}


# --------------------------------------------------------------------------- #
# MySQL 采集
# --------------------------------------------------------------------------- #

MYSQL_DIGEST_SQL = """
SELECT SCHEMA_NAME, DIGEST, DIGEST_TEXT, COUNT_STAR,
       SUM_TIMER_WAIT, MAX_TIMER_WAIT, SUM_ROWS_EXAMINED, SUM_ROWS_SENT, SUM_ERRORS
FROM performance_schema.events_statements_summary_by_digest
WHERE SCHEMA_NAME IS NOT NULL
  AND SCHEMA_NAME NOT IN ('performance_schema','mysql','information_schema','sys')
"""

MYSQL_LIVE_SQL = """
SELECT ID, USER, HOST, DB, COMMAND, TIME, STATE, INFO
FROM information_schema.PROCESSLIST
WHERE COMMAND <> 'Sleep' AND TIME >= %s AND INFO IS NOT NULL AND INFO <> ''
"""


def _probe_mysql_live(store, ds, conn, summary):
    cur = conn.cursor()
    threshold_s = _to_float(ds.get("live_threshold_s"), 2.0)
    cur.execute(MYSQL_LIVE_SQL, (threshold_s,))
    rows = cur.fetchall()
    active = set()
    seen = _LIVE_SEEN.setdefault(ds["id"], {})
    for r in rows:
        tid = str(r[0])
        key = ("mysql", tid)
        active.add(key)
        if key in seen:
            continue
        seen[key] = time.time()
        info = r[7] or ""
        if not info:
            continue
        _emit(store, ds,
              duration_ms=_to_float(r[5]) * 1000.0,
              statement=info, fingerprint=sql_fingerprint(info),
              name=sql_summary(info), db_name=r[3] or "", db_user=r[1] or "",
              peer=r[2] or "", thread_id=tid, rows_examined=None, rows_sent=None,
              status_code="unset", source="dbprobe-mysql-live",
              raw={"mode": "live", "state": r[6], "command": r[4],
                   "time_s": _to_float(r[5]), "threshold_s": threshold_s})
        summary["live"] += 1
        summary["inserted"] += 1
    for k in list(seen.keys()):
        if k not in active:
            seen.pop(k, None)


def _probe_mysql(store, ds, conn, summary):
    cur = conn.cursor()
    sql = MYSQL_DIGEST_SQL
    args = []
    if ds.get("database"):
        sql += " AND SCHEMA_NAME = %s"
        args.append(ds["database"])
    cur.execute(sql, args)
    rows = cur.fetchall()
    base = _get_baselines(store, ds["id"])
    min_ms = _to_float(ds.get("min_ms"), 100.0)
    interval = _to_int(ds.get("interval_sec"), 60)

    for r in rows:
        schema = r[0] or ""
        digest = r[1] or ""
        text = r[2] or ""
        fp_key = "%s::%s" % (schema, digest)
        cnt = _to_int(r[3])
        sum_ps = _to_float(r[4])          # 皮秒
        max_ps = _to_float(r[5])
        rex = _to_int(r[6])
        rsent = _to_int(r[7])
        errs = _to_int(r[8])
        # 统一换算成纳秒（1 ps = 0.001 ns）
        sum_ns = sum_ps / 1000.0
        max_ns = max_ps / 1000.0
        max_ms = max_ns / 1_000_000.0
        avg_ms_cum = (sum_ns / cnt / 1_000_000.0) if cnt else 0.0

        b = base.get(fp_key)
        if b is None:
            # 首次：建立基线，同时把历史累计的慢指纹作为初始快照立即呈现
            _upsert_baseline(store, ds["id"], fp_key, cnt, sum_ns, max_ns,
                             rex, rsent, errs, extra=text[:500])
            summary["baseline"] += 1
            if max_ms >= min_ms or avg_ms_cum >= min_ms:
                _emit(store, ds, duration_ms=max_ms, statement=text,
                      fingerprint=digest or sql_fingerprint(text),
                      name=sql_summary(text), db_name=schema,
                      db_user=ds.get("username") or "performance_schema",
                      peer="", thread_id="", rows_examined=None, rows_sent=None,
                      status_code="error" if errs > 0 else "unset",
                      source="dbprobe-mysql",
                      raw={"mode": "initial", "cumulative": True, "count": cnt,
                           "avg_ms": round(avg_ms_cum, 2), "max_ms": round(max_ms, 2),
                           "total_ms": round(sum_ns / 1_000_000.0, 2),
                           "rows_examined_cum": rex, "rows_sent_cum": rsent,
                           "errors": errs, "schema": schema})
                summary["inserted"] += 1
            continue

        dcnt = cnt - _to_int(b.get("count"))
        dsum_ns = sum_ns - _to_float(b.get("sum_wait_ns"))
        drex = rex - _to_int(b.get("rows_examined"))
        drsent = rsent - _to_int(b.get("rows_sent"))
        derrs = errs - _to_int(b.get("errors"))
        # MySQL 重启 / digest 被淘汰导致计数回退：重置基线，本轮不产生事件
        if dcnt < 0 or dsum_ns < 0 or drex < 0:
            _upsert_baseline(store, ds["id"], fp_key, cnt, sum_ns, max_ns,
                             rex, rsent, errs, extra=text[:500])
            continue
        prev_max_ns = _to_float(b.get("max_wait_ns"))
        _upsert_baseline(store, ds["id"], fp_key, cnt, sum_ns, max_ns,
                         rex, rsent, errs, extra=text[:500])
        if dcnt > 0:
            avg_ms = dsum_ns / dcnt / 1_000_000.0
            if avg_ms >= min_ms:
                _emit(store, ds, duration_ms=avg_ms, statement=text,
                      fingerprint=digest or sql_fingerprint(text),
                      name=sql_summary(text), db_name=schema,
                      db_user=ds.get("username") or "performance_schema",
                      peer="", thread_id="", rows_examined=drex, rows_sent=drsent,
                      status_code="error" if derrs > 0 else "unset",
                      source="dbprobe-mysql",
                      raw={"mode": "delta", "window_sec": interval, "count": dcnt,
                           "avg_ms": round(avg_ms, 2), "max_ms": round(max_ms, 2),
                           "total_ms": round(dsum_ns / 1_000_000.0, 2),
                           "errors": derrs, "schema": schema})
                summary["inserted"] += 1
            elif max_ns > prev_max_ns + 1_000_000.0 and max_ms >= min_ms:
                # 新增峰值触发：低流量/整体健康的实例上，窗口均值常年低于阈值，
                # 只靠均值判定会一条都采不到。当本轮出现比历史更高的单次耗时峰值且
                # 已超阈值时单独记一条，便于发现突发尖刺（每条指纹只在峰值抬升时记一次，
                # 基线随即更新，不会每轮重复）。
                _emit(store, ds, duration_ms=max_ms, statement=text,
                      fingerprint=digest or sql_fingerprint(text),
                      name=sql_summary(text), db_name=schema,
                      db_user=ds.get("username") or "performance_schema",
                      peer="", thread_id="", rows_examined=None, rows_sent=None,
                      status_code="error" if derrs > 0 else "unset",
                      source="dbprobe-mysql",
                      raw={"mode": "peak", "window_sec": interval, "count": dcnt,
                           "avg_ms": round(avg_ms, 2), "max_ms": round(max_ms, 2),
                           "prev_max_ms": round(prev_max_ns / 1_000_000.0, 2),
                           "total_ms": round(dsum_ns / 1_000_000.0, 2),
                           "errors": derrs, "schema": schema})
                summary["inserted"] += 1

    if ds.get("collect_live", 1):
        _probe_mysql_live(store, ds, conn, summary)


# --------------------------------------------------------------------------- #
# SQL Server 采集
# --------------------------------------------------------------------------- #

MSSQL_DIGEST_SQL = """
SELECT qs.sql_handle, qs.statement_start_offset AS sso, qs.statement_end_offset AS seo,
       qs.execution_count AS cnt, qs.total_elapsed_time AS total_us,
       qs.last_elapsed_time AS last_us, qs.max_elapsed_time AS max_us,
       qs.total_logical_reads AS reads, qs.total_physical_reads AS phys_reads,
       qs.total_worker_time AS worker_us, qs.last_execution_time AS last_exec,
       qs.query_hash AS qhash, st.text AS sql_text, DB_NAME(st.dbid) AS db_name
FROM sys.dm_exec_query_stats qs
CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
WHERE qs.last_elapsed_time > 0
"""

MSSQL_LIVE_SQL = """
SELECT r.session_id AS sid, r.status, r.wait_type, r.wait_time AS wait_ms,
       r.total_elapsed_time AS elapsed_us, r.cpu_time AS cpu_us,
       r.logical_reads AS reads, r.blocking_session_id AS blocked_by,
       DB_NAME(r.database_id) AS db_name,
       r.statement_start_offset AS sso, r.statement_end_offset AS seo,
       t.text AS sql_text,
       (SELECT c.client_net_address FROM sys.dm_exec_connections c
         WHERE c.session_id = r.session_id) AS peer
FROM sys.dm_exec_requests r
CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t
WHERE r.session_id <> @@SPID AND r.total_elapsed_time >= %s
"""


def _mssql_statement(full, sso, seo):
    """DMV 偏移按 UTF-16 字节计，除以 2 得到字符下标，截取当前语句。"""
    if not full:
        return ""
    try:
        s = _to_int(sso) // 2
        if seo is None or _to_int(seo) < 0:
            e = len(full)
        else:
            e = _to_int(seo) // 2
        if e <= s:
            e = len(full)
        piece = full[s:e].strip()
        return piece or full
    except Exception:
        return full


def _probe_mssql_live(store, ds, conn, summary):
    cur = conn.cursor()
    threshold_us = _to_float(ds.get("live_threshold_s"), 2.0) * 1_000_000.0
    cur.execute(MSSQL_LIVE_SQL, (threshold_us,))
    rows = cur.fetchall()
    active = set()
    seen = _LIVE_SEEN.setdefault(ds["id"], {})
    for r in rows:
        sid = str(r[0])
        key = ("mssql", sid)
        active.add(key)
        if key in seen:
            continue
        seen[key] = time.time()
        # 列顺序：0 sid,1 status,2 wait_type,3 wait_ms,4 elapsed_us,5 cpu_us,
        # 6 reads,7 blocked_by,8 db_name,9 sso,10 seo,11 sql_text,12 peer
        text = _mssql_statement(r[11], r[9], r[10])
        if not text:
            continue
        _emit(store, ds,
              duration_ms=_to_float(r[4]) / 1000.0,
              statement=text, fingerprint=sql_fingerprint(text),
              name=sql_summary(text), db_name=r[8] or "",
              db_user=ds.get("username") or "", peer=r[12] or "",
              thread_id=sid, rows_examined=_to_int(r[6]), rows_sent=None,
              status_code="unset", source="dbprobe-mssql-live",
              raw={"mode": "live", "status": r[1], "wait_type": r[2],
                   "wait_ms": _to_float(r[3]), "blocked_by": r[7],
                   "cpu_ms": _to_float(r[5]) / 1000.0,
                   "threshold_s": ds.get("live_threshold_s")})
        summary["live"] += 1
        summary["inserted"] += 1
    for k in list(seen.keys()):
        if k not in active:
            seen.pop(k, None)


def _probe_mssql(store, ds, conn, summary):
    cur = conn.cursor()
    cur.execute(MSSQL_DIGEST_SQL)
    rows = cur.fetchall()
    base = _get_baselines(store, ds["id"])
    min_ms = _to_float(ds.get("min_ms"), 100.0)
    interval = _to_int(ds.get("interval_sec"), 60)

    # sys.dm_exec_query_stats 的粒度是 (sql_handle, statement_start/end_offset,
    # plan_generation_num ...)。同一逻辑语句（相同 query_hash + 库）会因不同批处理句柄
    # 或不同执行计划而返回多行，且每行各自累计。必须先按逻辑键聚合（累计指标 SUM、
    # 极值 MAX），否则共享同一 fp_key 的多行在一轮内基于同一份旧基线重复差分、并互相
    # 覆盖基线，会导致每轮重复写入完全相同的增量记录。
    agg = {}
    for r in rows:
        qhash = _hex(r[11])
        full_text = r[12] or ""
        db_name = r[13] or "(server)"
        sso = _to_int(r[1])
        seo = _to_int(r[2])
        cnt = _to_int(r[3])
        total_us = _to_float(r[4])
        last_us = _to_float(r[5])
        max_us = _to_float(r[6])
        reads = _to_int(r[7])
        phys_reads = _to_int(r[8])
        worker_us = _to_float(r[9])
        last_exec = r[10]
        if qhash:
            fp_core = qhash
        else:
            # query_hash 缺失时退化为批处理句柄（罕见），保证不丢行
            fp_core = "handle:" + _hex(r[0])
        key = (db_name, fp_core)
        a = agg.get(key)
        if a is None:
            agg[key] = {
                "db": db_name, "fp_core": fp_core, "qhash": qhash,
                "cnt": cnt, "total_us": total_us, "last_us": last_us,
                "max_us": max_us, "reads": reads, "phys_reads": phys_reads,
                "worker_us": worker_us, "last_exec": last_exec,
                "sso": sso, "seo": seo, "text": full_text, "merged": 1,
            }
        else:
            a["cnt"] += cnt
            a["total_us"] += total_us
            a["reads"] += reads
            a["phys_reads"] += phys_reads
            a["worker_us"] += worker_us
            a["merged"] += 1
            if max_us > a["max_us"]:
                a["max_us"] = max_us
            if last_us > a["last_us"]:
                a["last_us"] = last_us
            # 用最近执行的那一行作为语句文本/偏移的展示代表
            if last_exec is not None and (
                    a["last_exec"] is None or str(last_exec) >= str(a["last_exec"])):
                a["last_exec"] = last_exec
                a["sso"] = sso
                a["seo"] = seo
                a["text"] = full_text

    for a in agg.values():
        db_name = a["db"]
        fp_core = a["fp_core"]
        qhash = a["qhash"]
        cnt = a["cnt"]
        total_us = a["total_us"]
        reads = a["reads"]
        phys_reads = a["phys_reads"]
        worker_us = a["worker_us"]
        max_us = a["max_us"]
        last_us = a["last_us"]
        sso = a["sso"]
        seo = a["seo"]
        full_text = a["text"]
        # 统一换算成纳秒（1 us = 1000 ns）
        sum_ns = total_us * 1000.0
        max_ns = max_us * 1000.0
        max_ms = max_us / 1000.0
        last_ms = last_us / 1000.0
        avg_ms_cum = (total_us / cnt / 1000.0) if cnt else 0.0
        text = _mssql_statement(full_text, sso, seo)
        # 逻辑键：库 + query_hash（不再含 statement_start_offset，避免同语句跨批处理偏移被拆散）
        fp_key = "%s::%s" % (db_name, fp_core)
        b = base.get(fp_key)

        if b is None:
            _upsert_baseline(store, ds["id"], fp_key, cnt, sum_ns, max_ns,
                             reads, 0, 0, extra=text[:500])
            summary["baseline"] += 1
            if max_ms >= min_ms or avg_ms_cum >= min_ms:
                _emit(store, ds, duration_ms=max_ms, statement=text,
                      fingerprint=qhash or sql_fingerprint(text),
                      name=sql_summary(text), db_name=db_name,
                      db_user=ds.get("username") or "dmv", peer="",
                      thread_id="", rows_examined=None, rows_sent=None,
                      status_code="unset", source="dbprobe-mssql",
                      raw={"mode": "initial", "cumulative": True, "count": cnt,
                           "avg_ms": round(avg_ms_cum, 2), "max_ms": round(max_ms, 2),
                           "last_ms": round(last_ms, 2),
                           "logical_reads_cum": reads, "physical_reads": phys_reads,
                           "worker_ms": round(worker_us / 1000.0, 2),
                           "last_exec": str(a["last_exec"] or ""), "db": db_name,
                           "merged_rows": a["merged"]})
                summary["inserted"] += 1
            continue

        dcnt = cnt - _to_int(b.get("count"))
        dsum_ns = sum_ns - _to_float(b.get("sum_wait_ns"))
        dreads = reads - _to_int(b.get("rows_examined"))
        if dcnt < 0 or dsum_ns < 0 or dreads < 0:
            # DMV 被清空 / 计划缓存回收导致累计值回退：重建基线，本轮不产生事件
            _upsert_baseline(store, ds["id"], fp_key, cnt, sum_ns, max_ns,
                             reads, 0, 0, extra=text[:500])
            continue
        _upsert_baseline(store, ds["id"], fp_key, cnt, sum_ns, max_ns,
                         reads, 0, 0, extra=text[:500])
        if dcnt > 0:
            avg_ms = dsum_ns / dcnt / 1_000_000.0
            if avg_ms >= min_ms or last_ms >= min_ms:
                _emit(store, ds, duration_ms=avg_ms, statement=text,
                      fingerprint=qhash or sql_fingerprint(text),
                      name=sql_summary(text), db_name=db_name,
                      db_user=ds.get("username") or "dmv", peer="",
                      thread_id="", rows_examined=dreads, rows_sent=None,
                      status_code="unset", source="dbprobe-mssql",
                      raw={"mode": "delta", "window_sec": interval, "count": dcnt,
                           "avg_ms": round(avg_ms, 2), "max_ms": round(max_ms, 2),
                           "last_ms": round(last_ms, 2),
                           "logical_reads_delta": dreads,
                           "physical_reads": phys_reads,
                           "worker_ms": round(worker_us / 1000.0, 2),
                           "merged_rows": a["merged"], "db": db_name})
                summary["inserted"] += 1

    if ds.get("collect_live", 1):
        _probe_mssql_live(store, ds, conn, summary)


# --------------------------------------------------------------------------- #
# 连接池水位采集
#
# 慢 SQL 与「连接被打满」通常是一件事的两面：一条 9s 的大图查询会把池里的连接
# 长时间占住，并发一高，池就扩到上限，MySQL 侧 max_connections 见顶。
# 所以除了抓慢 SQL 本身，还要盯住连接池的三个量：
#   1) 全局水位 Threads_connected / max_connections（还有多少余量）
#   2) 客户端分布（哪个 pod / 副本持有多少条，是否只增不减 ＝ 池没回收）
#   3) 活跃 vs Sleep（Sleep 多说明连接闲着没释放；活跃且时间长说明慢查询占位）
# 每轮巡检顺带采一次，独立成表做时序，不参与慢 SQL 的增量差分。
# --------------------------------------------------------------------------- #

POOL_WARN_PCT = 80.0    # 全局连接水位预警线
POOL_CRIT_PCT = 95.0    # 接近打满
POOL_HOST_WARN = 8      # 单客户端 IP 连接数预警线（池容量/泄漏信号）

_MYSQL_POOL_STATUS_SQL = """
SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Threads_connected','Threads_running','Threads_created',
  'Max_used_connections','Aborted_connects','Aborted_clients','Connections','Uptime')
"""

_MYSQL_POOL_PROCESSLIST_SQL = """
SELECT USER, HOST, DB, COMMAND, TIME, LEFT(INFO, 300)
FROM information_schema.PROCESSLIST
"""

# 每个客户端 IP 的累计语句数与累计耗时。直接用 performance_schema 的数值列：
# sys.host_summary 里的 statement_latency 已被 format_pico_time() 转成 "5.22 min" 字符串，
# 拿去做算术会丢精度，所以数值口径走 P_S 原始表（SUM_TIMER_WAIT 单位皮秒）。
_MYSQL_POOL_HOST_SQL = """
SELECT HOST, SUM(COUNT_STAR) AS statements,
       ROUND(SUM(SUM_TIMER_WAIT) / 1000000000000, 1) AS latency_s
FROM performance_schema.events_statements_summary_by_host_by_event_name
GROUP BY HOST
"""

_MYSQL_POOL_HOST_SQL_FALLBACK = """
SELECT host, CAST(statements AS SIGNED) AS statements,
       ROUND(TIME_TO_SEC(statement_latency), 1) AS latency_s
FROM sys.host_summary
"""

_MSSQL_POOL_SQL = """
SELECT
  (SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE is_user_process = 1),
  (SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id > 50),
  (SELECT CAST(value AS INT) FROM sys.configurations WHERE name = 'user connections'),
  (SELECT COUNT(*) FROM sys.dm_exec_connections)
"""

_MSSQL_POOL_HOST_SQL = """
SELECT client_net_address, COUNT(*) FROM sys.dm_exec_connections
WHERE client_net_address IS NOT NULL GROUP BY client_net_address
"""


def _strip_port(host):
    """PROCESSLIST.HOST 形如 10.0.0.18:52134，去掉端口便于按实例聚合。"""
    h = str(host or "")
    if not h or h.startswith("/"):     # 本地 socket 保留原样
        return h
    if ":" in h:
        return h.rsplit(":", 1)[0]
    return h


def _collect_pool_mysql(ds, conn):
    cur = conn.cursor()
    cur.execute(_MYSQL_POOL_STATUS_SQL)
    st = {str(k): _to_int(v) for k, v in cur.fetchall()}
    cur.execute("SELECT @@max_connections")
    max_conn = _to_int(cur.fetchone()[0])
    cur.execute(_MYSQL_POOL_PROCESSLIST_SQL)
    plist = cur.fetchall()

    threshold = _to_float(ds.get("live_threshold_s"), 2.0)
    hosts, users, dbs = {}, {}, {}
    sleep_n = active_n = max_idle = 0
    long_running = []
    for user, host, db, cmd, t, info in plist:
        ip = _strip_port(host)
        t = _to_int(t)
        is_sleep = (cmd == "Sleep")
        if is_sleep:
            sleep_n += 1
            max_idle = max(max_idle, t)
        else:
            active_n += 1
            if t >= threshold and info:
                long_running.append({"time_s": t, "user": user or "", "ip": ip,
                                     "db": db or "",
                                     "info": " ".join(str(info).split())[:200]})
        h = hosts.setdefault(ip, {"ip": ip, "count": 0, "sleep": 0, "active": 0,
                                  "max_idle_s": 0, "statements": None, "latency_s": None})
        h["count"] += 1
        if is_sleep:
            h["sleep"] += 1
            h["max_idle_s"] = max(h["max_idle_s"], t)
        else:
            h["active"] += 1
        u = users.setdefault(user or "", {"user": user or "", "count": 0})
        u["count"] += 1
        d = dbs.setdefault(db or "(未选库)", {"db": db or "(未选库)", "count": 0})
        d["count"] += 1

    try:
        try:
            cur.execute(_MYSQL_POOL_HOST_SQL)
        except Exception:
            cur.execute(_MYSQL_POOL_HOST_SQL_FALLBACK)
        for ip, stmts, lat in cur.fetchall():
            h = hosts.get(_strip_port(ip))
            if h:
                h["statements"] = _to_int(stmts)
                h["latency_s"] = round(_to_float(lat), 1)
    except Exception:
        pass  # 统计表不可用不影响水位采集

    connected = st.get("Threads_connected", sum(h["count"] for h in hosts.values()))
    return {
        "threads_connected": connected,
        "threads_running": st.get("Threads_running", 0),
        "max_connections": max_conn,
        "max_used_connections": st.get("Max_used_connections", 0),
        "connections_total": st.get("Connections", 0),
        "threads_created": st.get("Threads_created", 0),
        "aborted_connects": st.get("Aborted_connects", 0),
        "aborted_clients": st.get("Aborted_clients", 0),
        "active_count": active_n,
        "sleep_count": sleep_n,
        "max_idle_s": max_idle,
        "hosts": sorted(hosts.values(), key=lambda x: -x["count"]),
        "users": sorted(users.values(), key=lambda x: -x["count"]),
        "dbs": sorted(dbs.values(), key=lambda x: -x["count"]),
        "long_running": sorted(long_running, key=lambda x: -x["time_s"])[:10],
    }


def _collect_pool_mssql(ds, conn):
    cur = conn.cursor()
    cur.execute(_MSSQL_POOL_SQL)
    sess, running, max_cfg, total = [_to_int(x) for x in cur.fetchone()]
    max_conn = max_cfg if max_cfg > 0 else 32767   # 0 = 不限制，SQL Server 上限 32767
    hosts = {}
    try:
        cur.execute(_MSSQL_POOL_HOST_SQL)
        for ip, n in cur.fetchall():
            hosts[_strip_port(ip)] = {"ip": _strip_port(ip), "count": _to_int(n),
                                      "sleep": 0, "active": 0, "max_idle_s": 0,
                                      "statements": None, "latency_s": None}
    except Exception:
        pass
    return {
        "threads_connected": sess, "threads_running": running,
        "max_connections": max_conn, "max_used_connections": sess,
        "connections_total": total, "threads_created": 0,
        "aborted_connects": 0, "aborted_clients": 0,
        "active_count": running, "sleep_count": max(0, sess - running),
        "max_idle_s": 0,
        "hosts": sorted(hosts.values(), key=lambda x: -x["count"]),
        "users": [], "dbs": [], "long_running": [],
    }


def _pool_alerts(s, prev):
    out = []
    conn_n = _to_int(s["threads_connected"])
    max_n = max(1, _to_int(s["max_connections"]))
    pct = conn_n * 100.0 / max_n
    if pct >= POOL_CRIT_PCT:
        out.append({"level": "crit", "code": "pool_saturated",
                    "text": "连接水位 %.1f%%（%d/%d），已接近打满" % (pct, conn_n, max_n)})
    elif pct >= POOL_WARN_PCT:
        out.append({"level": "warn", "code": "pool_high",
                    "text": "连接水位 %.1f%%（%d/%d）" % (pct, conn_n, max_n)})
    hot = [h for h in s["hosts"] if _to_int(h["count"]) >= POOL_HOST_WARN]
    if hot:
        out.append({"level": "warn", "code": "pool_host_hot",
                    "text": "单客户端连接数偏高：%s 持有 %d 条，注意池容量是否只增不减"
                            % (hot[0]["ip"] or "?", _to_int(hot[0]["count"]))})
    if s.get("long_running"):
        lr = s["long_running"][0]
        out.append({"level": "warn", "code": "slow_holding",
                    "text": "慢查询占用连接 %.0fs：%s" % (lr["time_s"], (lr["info"] or "")[:70])})
    if prev:
        d_ac = _to_int(s["aborted_connects"]) - _to_int(prev["aborted_connects"])
        d_acli = _to_int(s["aborted_clients"]) - _to_int(prev["aborted_clients"])
        if d_ac > 0:
            out.append({"level": "crit", "code": "conn_refused",
                        "text": "本轮新增 %d 次连接被拒（Aborted_connects），连接可能已被打满" % d_ac})
        if d_acli > 0:
            out.append({"level": "warn", "code": "client_abort",
                        "text": "本轮 %d 个客户端异常断开（Aborted_clients）" % d_acli})
    return out


def collect_pool(store, ds, conn, summary):
    """采一次连接池水位并入 pool_samples；失败不影响本轮慢 SQL 采集。"""
    try:
        sample = (_collect_pool_mysql(ds, conn) if ds["db_type"] == "mysql"
                  else _collect_pool_mssql(ds, conn))
        prev = store._conn().execute(
            "SELECT aborted_connects, aborted_clients FROM pool_samples "
            "WHERE datasource_id=? ORDER BY ts_ns DESC LIMIT 1", (ds["id"],)).fetchone()
        sample["alerts"] = _pool_alerts(sample, prev)
        ts_ns = int(time.time() * 1_000_000_000)
        conn_n = _to_int(sample["threads_connected"])
        max_n = max(1, _to_int(sample["max_connections"]))
        store._conn().execute(
            "INSERT INTO pool_samples(datasource_id, ts_ns, threads_connected, threads_running,"
            " max_connections, max_used_connections, connections_total, threads_created,"
            " aborted_connects, aborted_clients, active_count, sleep_count, max_idle_s,"
            " hosts_json, users_json, dbs_json, alerts_json)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (ds["id"], ts_ns, conn_n, _to_int(sample["threads_running"]), max_n,
             _to_int(sample["max_used_connections"]), _to_int(sample["connections_total"]),
             _to_int(sample["threads_created"]), _to_int(sample["aborted_connects"]),
             _to_int(sample["aborted_clients"]), _to_int(sample["active_count"]),
             _to_int(sample["sleep_count"]), _to_int(sample["max_idle_s"]),
             json.dumps(sample["hosts"], ensure_ascii=False),
             json.dumps(sample["users"], ensure_ascii=False),
             json.dumps(sample["dbs"], ensure_ascii=False),
             json.dumps(sample["alerts"], ensure_ascii=False)))
        # 卡片上直接展示：连接 35/500 · 7%
        summary["pool"] = {
            "connected": conn_n, "max": max_n,
            "pct": round(conn_n * 100.0 / max_n, 1),
            "running": _to_int(sample["threads_running"]),
            "active": _to_int(sample["active_count"]),
            "sleep": _to_int(sample["sleep_count"]),
            "clients": len(sample["hosts"]),
            "alerts": len(sample["alerts"]),
        }
        return summary["pool"]
    except Exception as e:  # noqa: BLE001
        log("pool collect failed ds=%s: %r" % (ds.get("name"), e))
        return None


_POOL_RANGES = {"1h": 3600, "6h": 21600, "12h": 43200, "24h": 86400, "7d": 604800, "30d": 2592000}


def query_pool(store, ds_id, params):
    """连接池时序 + 最新快照 + 客户端分布 + 告警。"""
    rng = (params.get("range") or ["24h"])[0]
    span = _POOL_RANGES.get(rng, 86400)
    if rng == "all":
        span = 30 * 86400
    now = time.time()
    from_s = now - span
    if params.get("from"):
        try:
            from_s = float(params["from"][0])
            span = max(60.0, now - from_s)
        except (TypeError, ValueError):
            pass
    rows = store._conn().execute(
        "SELECT * FROM pool_samples WHERE datasource_id=? AND ts_ns>=? ORDER BY ts_ns",
        (ds_id, int(from_s * 1_000_000_000))).fetchall()
    ds = store._conn().execute("SELECT * FROM datasources WHERE id=?", (ds_id,)).fetchone()
    # 该数据源的池样本历史（不受窗口限制）：用于在界面上说明“历史从何时开始积累”，
    # 避免选了 30 天却只看到今天一根柱时误以为没有存储。
    hist_from, hist_n = store._conn().execute(
        "SELECT MIN(ts_ns), COUNT(*) FROM pool_samples WHERE datasource_id=?",
        (ds_id,)).fetchone()
    hist_from = int(hist_from or 0)
    hist_n = int(hist_n or 0)

    base = {"ok": True, "range": rng, "datasource": None, "samples": len(rows)}
    if ds:
        base["datasource"] = {"id": ds["id"], "name": ds["name"], "db_type": ds["db_type"],
                              "host": ds["host"], "port": ds["port"],
                              "database": ds["database"], "interval_sec": ds["interval_sec"],
                              "enabled": ds["enabled"], "last_status": ds["last_status"]}
    if not rows:
        base.update({"empty": True, "latest": None, "series": [], "hosts": [],
                     "users": [], "dbs": [], "alerts": [], "peak": None,
                     "bucket_sec": 0,
                     "coverage": {"from_ns": 0, "to_ns": int(now * 1_000_000_000),
                                  "span_sec": 0, "samples": 0,
                                  "history_from_ns": hist_from, "history_samples": hist_n}})
        return base

    latest = rows[-1]
    alerts = json.loads(latest["alerts_json"] or "[]")
    series = []
    # 分桶按「实际有数据的跨度」算，而不是按请求窗口：
    # 请求 30 天但只积累了 5 小时时，若按 30 天分桶会把 5 小时压成一根柱。
    cov_from_s = max(from_s, rows[0]["ts_ns"] / 1e9)
    eff_span = max(60.0, now - cov_from_s)
    bucket = max(60, min(21600, int(eff_span / 120)))
    acc = {}
    for r in rows:
        k = int(r["ts_ns"] // (bucket * 1_000_000_000))
        a = acc.get(k)
        if a is None:
            acc[k] = a = {"n": 0, "conn": 0, "running": 0, "active": 0,
                          "max_conn": 0, "pct": 0.0}
        a["n"] += 1
        a["conn"] += r["threads_connected"]
        a["running"] = max(a["running"], r["threads_running"])
        a["active"] += r["active_count"]
        a["max_conn"] = max(a["max_conn"], r["max_connections"])
        a["pct"] += (r["threads_connected"] * 100.0 / max(1, r["max_connections"]))
    for k in sorted(acc):
        a = acc[k]
        series.append({"ts_ns": k * bucket * 1_000_000_000,
                       "conn": round(a["conn"] / a["n"], 1),
                       "running": a["running"],
                       "active": round(a["active"] / a["n"], 1),
                       "max_conn": a["max_conn"],
                       "pct": round(a["pct"] / a["n"], 1)})

    peak_conn = max(r["threads_connected"] for r in rows)
    return {
        "ok": True, "range": rng, "samples": len(rows), "bucket_sec": bucket,
        "coverage": {"from_ns": int(cov_from_s * 1_000_000_000),
                     "to_ns": int(now * 1_000_000_000),
                     "span_sec": int(eff_span), "samples": len(rows),
                     "history_from_ns": hist_from, "history_samples": hist_n},
        "datasource": base["datasource"],
        "latest": {
            "ts_ns": latest["ts_ns"],
            "connected": latest["threads_connected"],
            "running": latest["threads_running"],
            "max_connections": latest["max_connections"],
            "pct": round(latest["threads_connected"] * 100.0 / max(1, latest["max_connections"]), 1),
            "max_used": latest["max_used_connections"],
            "connections_total": latest["connections_total"],
            "threads_created": latest["threads_created"],
            "aborted_connects": latest["aborted_connects"],
            "aborted_clients": latest["aborted_clients"],
            "active": latest["active_count"],
            "sleep": latest["sleep_count"],
            "max_idle_s": latest["max_idle_s"],
        },
        "peak": {"connected": peak_conn,
                 "pct": round(peak_conn * 100.0 / max(1, latest["max_connections"]), 1),
                 "max_used": max(r["max_used_connections"] for r in rows)},
        "series": series,
        "hosts": json.loads(latest["hosts_json"] or "[]"),
        "users": json.loads(latest["users_json"] or "[]"),
        "dbs": json.loads(latest["dbs_json"] or "[]"),
        "alerts": alerts,
    }


# --------------------------------------------------------------------------- #
# 一轮采集 + 调度
# --------------------------------------------------------------------------- #

def probe_once(store, ds, manual=False):
    ds = dict(ds)
    summary = {
        "datasource_id": ds["id"], "name": ds["name"], "db_type": ds["db_type"],
        "inserted": 0, "baseline": 0, "live": 0, "errors": 0,
        "manual": bool(manual), "at_ns": int(time.time() * 1_000_000_000),
    }
    conn = None
    try:
        conn = connect(ds)
        if ds["db_type"] == "mysql":
            _probe_mysql(store, ds, conn, summary)
        else:
            _probe_mssql(store, ds, conn, summary)
        # 连接池水位与慢 SQL 同轮采集：一条慢查询会占住连接，两者必须一起看
        collect_pool(store, ds, conn, summary)
        _set_status(store, ds["id"], "ok", "", summary)
        log("probe ok ds=%s(%s) inserted=%d baseline=%d live=%d" % (
            ds["name"], ds["db_type"], summary["inserted"],
            summary["baseline"], summary["live"]))
        return summary
    except Exception as e:
        summary["errors"] = 1
        summary["error"] = str(e)
        _set_status(store, ds["id"], "error", str(e), summary)
        log("probe FAIL ds=%s: %r\n%s" % (ds.get("name"), e, traceback.format_exc(limit=2)))
        raise
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


_STOP = threading.Event()
_THREAD = None


def start(store):
    global _THREAD
    if _THREAD and _THREAD.is_alive():
        return
    _STOP.clear()
    _THREAD = threading.Thread(target=_loop, args=(store,), daemon=True,
                               name="slowsql-db-probe")
    _THREAD.start()
    log("active probe scheduler started")


def stop():
    _STOP.set()


def _loop(store):
    next_run = {}
    if _STOP.wait(3):  # 启动后稍等，避免与 hub 启动抢资源
        return
    while not _STOP.is_set():
        try:
            for ds in list_datasources(store, mask=False):
                if not ds.get("enabled"):
                    continue
                now = time.time()
                nxt = next_run.get(ds["id"], 0)
                if now >= nxt:
                    interval = max(10, _to_int(ds.get("interval_sec"), 60))
                    next_run[ds["id"]] = time.time() + interval
                    try:
                        probe_once(store, ds)
                    except Exception:
                        pass  # 状态已在 probe_once 内落库
        except Exception as e:
            log("scheduler loop error: %r" % e)
        if _STOP.wait(5):
            return
