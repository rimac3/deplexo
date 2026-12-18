#!/bin/sh
# 低内存启动：
#   - Node 只负责「部署」：下载并启动 xray / cloudflared、生成订阅，完成后退出（省下约 40MB 常驻内存）
#   - 订阅与首页由 busybox httpd（约 1MB）常驻提供
# 找不到 httpd，或设置环境变量 LOW_MEM=0 时，退回到原来的「Node 常驻」模式。
cd "$(dirname "$0")" || exit 1

PORT_="${SERVER_PORT:-${PORT:-3000}}"

HTTPD=""
if command -v busybox-extras >/dev/null 2>&1 && busybox-extras --list 2>/dev/null | grep -qx httpd; then
  HTTPD="busybox-extras httpd"
elif command -v busybox >/dev/null 2>&1 && busybox --list 2>/dev/null | grep -qx httpd; then
  HTTPD="busybox httpd"
elif command -v httpd >/dev/null 2>&1; then
  HTTPD="httpd"
fi

if [ "${LOW_MEM:-1}" = "0" ] || [ -z "$HTTPD" ]; then
  echo "[start] full Node mode (LOW_MEM=${LOW_MEM:-1}, httpd='${HTTPD}')"
  exec node index.js
fi

WWW_DIR="${WWW_DIR:-/tmp/www}"
if ! mkdir -p "$WWW_DIR" 2>/dev/null || [ ! -w "$WWW_DIR" ]; then
  WWW_DIR=/var/tmp/www
  mkdir -p "$WWW_DIR" || { echo "[start] cannot create web dir, full Node mode"; exec node index.js; }
fi
if [ -f index.html ]; then
  cp -f index.html "$WWW_DIR/index.html"
else
  echo "Hello world!<br><br>You can access /${SUB_PATH:-sub} to get your nodes!" > "$WWW_DIR/index.html"
fi

export WWW_DIR HANDOFF=1
echo "[start] low-memory mode: Node exits after setup, '$HTTPD' serves $WWW_DIR on :$PORT_"
node index.js &
exec $HTTPD -f -p "$PORT_" -h "$WWW_DIR"
