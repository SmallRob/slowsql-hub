#!/usr/bin/env bash
# slowsql-hub 幂等部署/启停脚本（独立 compose 项目，不触碰任何其它栈）
#
# 用法:
#   ./deploy-hub.sh build   # 本地构建镜像（需 tag 与 compose 中一致）
#   ./deploy-hub.sh up      # 拉起 / 更新服务
#   ./deploy-hub.sh down    # 停止并移除容器（数据目录 ./data 保留）
#   ./deploy-hub.sh status  # 容器状态
#   ./deploy-hub.sh logs    # 跟踪日志
#   ./deploy-hub.sh health  # 调 /health 自检
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
PROJECT="slowsql-hub"
IMAGE="${SLOWSQL_HUB_IMAGE:-slowsql-hub:latest}"

[ -f "$SCRIPT_DIR/.env" ] && set -a && source "$SCRIPT_DIR/.env" && set +a

docker_compose() {
  if docker compose version >/dev/null 2>&1; then
    docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
  else
    docker-compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
  fi
}

ACTION="${1:-up}"
case "$ACTION" in
  build)
    docker build -t "$IMAGE" -f "$SCRIPT_DIR/Dockerfile" "$SCRIPT_DIR"
    echo "[slowsql-hub] built $IMAGE"
    ;;
  up)
    mkdir -p "$SCRIPT_DIR/data"
    docker_compose up -d --remove-orphans
    echo "[slowsql-hub] up. UI/OTLP: http://$(hostname -i 2>/dev/null || echo '<host>'):${SLOWSQL_HUB_PORT:-8080}"
    ;;
  down)    docker_compose down; echo "[slowsql-hub] down (data preserved in ./data)" ;;
  status|ps) docker_compose ps ;;
  logs)    docker_compose logs --tail=100 -f ;;
  health)
    PORT="${SLOWSQL_HUB_PORT:-8080}"
    curl -fsS "http://127.0.0.1:${PORT}/health" | python3 -m json.tool
    ;;
  *) echo "usage: $0 {build|up|down|status|logs|health}" >&2; exit 2 ;;
esac
