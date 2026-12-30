# 独立常驻的慢 SQL 上报、查询与主动巡检服务。
# 主服务 slowsql_hub.py 仅用 Python 标准库；db_probe.py 主动巡检
# MySQL / SQL Server 时按需加载 pymysql / pymssql（见 requirements.txt）。
FROM python:3.10-slim

WORKDIR /app

# 依赖源可通过 --build-arg 覆盖（例如内网或国内镜像）
ARG PIP_INDEX_URL=https://pypi.org/simple
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --timeout 60 --retries 3 \
      -i ${PIP_INDEX_URL} -r /app/requirements.txt

COPY slowsql_hub.py /app/slowsql_hub.py
COPY db_probe.py /app/db_probe.py
COPY web /app/web

ENV HTTP_HOST=0.0.0.0 \
    HTTP_PORT=8080 \
    DB_PATH=/data/slowsql.db \
    RETENTION_DAYS=30 \
    TZ=Asia/Shanghai

EXPOSE 8080
VOLUME ["/data"]
CMD ["python3", "/app/slowsql_hub.py"]
