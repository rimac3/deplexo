#!/bin/sh
# 低内存模式的后台守护（约 1MB）：
#   1) 定期输出内存占用 [mem]（cgroup 用量、anon/file/shmem 分项、各进程 RSS）
#   2) 输出 cloudflared 最近的警告/错误，并截断它的日志文件，避免日志无限增长
# 用法: supervise.sh <boot.log 路径> <内存日志间隔(分钟, 0=不输出)> [名称:pid ...]
log="$1"
min="$2"
shift 2
case "$min" in ''|*[!0-9]*) min=10 ;; esac
t=$((min * 60))
[ "$t" -gt 0 ] || t=600

sleep "${SUP_FIRST_DELAY:-30}"

mb() { echo $(( $1 / 1048576 )); }

while true; do
  if [ "$min" -gt 0 ]; then
    cur=$(cat /sys/fs/cgroup/memory.current 2>/dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes 2>/dev/null)
    max=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || cat /sys/fs/cgroup/memory/memory.limit_in_bytes 2>/dev/null)
    out="[mem]"
    if [ -n "$cur" ]; then
      case "$max" in
        ''|max) lim=unlimited ;;
        *) if [ "$max" -gt 1000000000000000 ] 2>/dev/null; then lim=unlimited; else lim="$(mb "$max")MB"; fi ;;
      esac
      out="$out cgroup=$(mb "$cur")MB/$lim"
    fi
    if [ -r /sys/fs/cgroup/memory.stat ]; then
      st=$(awk '$1=="anon"{a=$2} $1=="file"{f=$2} $1=="shmem"{s=$2} END{printf "anon=%dMB file=%dMB shmem=%dMB", a/1048576, f/1048576, s/1048576}' /sys/fs/cgroup/memory.stat)
      out="$out $st"
    fi
    for kv in "$@"; do
      name=${kv%%:*}
      pid=${kv##*:}
      rss=$(awk '/^VmRSS:/{printf "%d", $2/1024}' "/proc/$pid/status" 2>/dev/null)
      out="$out $name=${rss:-gone}MB"
    done
    echo "$out"
  fi
  if [ -f "$log" ]; then
    grep -E ' (ERR|WRN) ' "$log" 2>/dev/null | tail -n 5 | cut -c1-300 | sed 's/^/[cloudflared] /'
    : > "$log"
  fi
  sleep "$t"
done
