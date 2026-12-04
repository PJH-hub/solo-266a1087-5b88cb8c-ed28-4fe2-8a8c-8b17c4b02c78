#!/usr/bin/env bash
# Runnable curl walkthrough for the GSB range-cache API.
#
# Starts from an already-running stack:
#   docker compose up -d --build
# or locally:
#   PYTHONPATH=. python3 -m app.origin_server --port 8081 &
#   PYTHONPATH=. python3 -m app.cache_api  --port 8080 --origin http://127.0.0.1:8081 &
#
# Usage:
#   bash examples/curl_walkthrough.sh
#   ORIGIN=http://127.0.0.1:8081 CACHE=http://127.0.0.1:8080 bash examples/curl_walkthrough.sh

set -euo pipefail

ORIGIN="${ORIGIN:-http://127.0.0.1:8081}"
CACHE="${CACHE:-http://127.0.0.1:8080}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

say() { printf '\n\033[1;36m--- %s ---\033[0m\n' "$*"; }
run() { printf '$ %s\n' "$*"; eval "$@"; }

wait_health() {
  local url="$1" tries=0
  until curl -fsS "$url/healthz" >/dev/null 2>&1; do
    tries=$((tries + 1))
    [ "$tries" -lt 60 ] || { echo "service not healthy: $url"; exit 1; }
    sleep 0.5
  done
}

say "等待服务健康"
wait_health "$ORIGIN"
wait_health "$CACHE"

say "0. 重置源站控制状态与缓存"
run "curl -sS -X POST $ORIGIN/control/reset"
run "curl -sS -X POST $CACHE/admin/reset"

say "1. 发现同名文件的两个强 ETag（版本）"
curl -sS "$ORIGIN/files/clip.mp4/versions" | tee "$TMP/versions.json"
E1="$(python3 -c 'import json,sys; print(next(v["etag"] for v in json.load(open(sys.argv[1]))["versions"] if v["version"]=="v1"))' "$TMP/versions.json")"
E2="$(python3 -c 'import json,sys; print(next(v["etag"] for v in json.load(open(sys.argv[1]))["versions"] if v["version"]=="v2"))' "$TMP/versions.json")"
echo "E1=$E1"; echo "E2=$E2"

say "2. 冷启动取片 bytes=0-1999（带强 ETag 钉版本）-> MISS, 回源 1 次"
run "curl -sS -D $TMP/h1 -o $TMP/b1 -H 'Range: bytes=0-1999' -H 'If-Match: $E1' $CACHE/cache/clip.mp4"
grep -iE 'HTTP/|ETag:|Content-Range:|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:' "$TMP/h1"
echo "body bytes: $(wc -c < "$TMP/b1")"

say "3. 重叠拖动 bytes=1000-2999 -> PARTIAL，只补 2000-2999"
run "curl -sS -D $TMP/h2 -o $TMP/b2 -H 'Range: bytes=1000-2999' -H 'If-Match: $E1' $CACHE/cache/clip.mp4"
grep -iE 'HTTP/|Content-Range:|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:' "$TMP/h2"
echo "body bytes: $(wc -c < "$TMP/b2")"

say "4. 回头拖 bytes=0-2999 -> HIT，零回源"
run "curl -sS -D $TMP/h3 -o $TMP/b3 -H 'Range: bytes=0-2999' -H 'If-Match: $E1' $CACHE/cache/clip.mp4"
grep -iE 'HTTP/|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:' "$TMP/h3"

say "5. 合并回源预算演示：先缓存 [4000,4999]，再用 merge + budget=1000 取 [3000,6999]"
run "curl -sS -o /dev/null -H 'Range: bytes=4000-4999' -H 'If-Match: $E1' $CACHE/cache/clip.mp4"
run "curl -sS -D $TMP/h4 -o $TMP/b4 -H 'Range: bytes=3000-6999' -H 'If-Match: $E1' '$CACHE/cache/clip.mp4?strategy=merge&merge_budget=1000'"
grep -iE 'HTTP/|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:|X-Merge-Overfetch-Bytes:' "$TMP/h4"

say "6. 模拟源站失败：清空缓存后注入一次 HTTP 500，缓存整次 502 且不入缓存"
run "curl -sS -X POST $CACHE/admin/reset"
run "curl -sS -X POST -H 'Content-Type: application/json' -d '{\"mode\":\"http500\",\"times\":1}' $ORIGIN/control/fail"
run "curl -sS -D $TMP/h5 -o $TMP/e5 -w 'http_status=%{http_code}\n' -H 'Range: bytes=0-999' -H 'If-Match: $E1' $CACHE/cache/clip.mp4 || true"
grep -iE 'HTTP/|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:' "$TMP/h5" || true
cat "$TMP/e5"; echo

say "7. 换版中断：脚本在第 1 个补取段后把 clip.mp4 切到 v2，随后用旧 ETag 取两段窗口"
run "curl -sS -X POST $ORIGIN/control/reset"
run "curl -sS -X POST $CACHE/admin/reset"
run "curl -sS -o /dev/null -H 'Range: bytes=4000-4999' -H 'If-Match: $E1' $CACHE/cache/clip.mp4"
run "curl -sS -X POST -H 'Content-Type: application/json' -d '{\"actions\":[{\"file\":\"clip.mp4\",\"version\":\"v2\",\"after_requests\":1}]}' $ORIGIN/control/script"
run "curl -sS -D $TMP/h6 -o $TMP/e6 -w 'http_status=%{http_code}\n' -H 'Range: bytes=0-9999' -H 'If-Match: $E1' -H 'X-Fetch-Strategy: segments' $CACHE/cache/clip.mp4 || true"
grep -iE 'HTTP/|X-Origin-Requests:|X-Origin-Bytes:' "$TMP/h6" || true
python3 -m json.tool "$TMP/e6" | sed -n '1,40p'

say "8. 用新 ETag $E2 重试 -> 成功；再拖一次 -> HIT"
run "curl -sS -D $TMP/h7 -o $TMP/b7 -H 'Range: bytes=0-9999' -H 'If-Match: $E2' $CACHE/cache/clip.mp4"
grep -iE 'HTTP/|ETag:|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:' "$TMP/h7"
run "curl -sS -D $TMP/h8 -o /dev/null -H 'Range: bytes=0-9999' -H 'If-Match: $E2' $CACHE/cache/clip.mp4"
grep -iE 'HTTP/|X-Cache-Status:|X-Origin-Requests:' "$TMP/h8"

say "9. 清除与在途补片交错：用 hold 把首次回源停在源站，DELETE 后再放行"
run "curl -sS -X POST $ORIGIN/control/reset"
run "curl -sS -X POST $CACHE/admin/reset"
run "curl -sS -X POST -H 'Content-Type: application/json' -d '{\"times\":1,\"file\":\"clip.mp4\"}' $ORIGIN/control/hold"
# Start a cold first fetch in the background; it will park at the origin.
curl -sS -D "$TMP/h9" -o "$TMP/b9" -H 'Range: bytes=0-3999' -H "If-Match: $E1" \
  "$CACHE/cache/clip.mp4" &
GET_PID=$!
echo "background GET pid=$GET_PID; waiting for origin to hold it..."
for i in $(seq 1 200); do
  HOLD="$(curl -sS "$ORIGIN/control/hold")"
  case "$HOLD" in *'"reached": true'*|*'"reached":true'*) break ;; esac
  sleep 0.02
done
echo "$HOLD"
run "curl -sS -X DELETE '$CACHE/admin/cache/clip.mp4?etag=$E1'"
run "curl -sS -X POST $ORIGIN/control/release"
wait "$GET_PID"
grep -iE 'HTTP/|Content-Range:|X-Cache-Status:|X-Origin-Requests:|X-Origin-Bytes:|X-Cache-Commit:' "$TMP/h9"
echo "body bytes: $(wc -c < "$TMP/b9")  (no zero-fill expected)"
run "curl -sS $CACHE/admin/cache"
say "随后首次取片按冷缓存回源"
run "curl -sS -D $TMP/h10 -o /dev/null -H 'Range: bytes=0-3999' -H \"If-Match: $E1\" $CACHE/cache/clip.mp4"
grep -iE 'HTTP/|X-Cache-Status:|X-Origin-Requests:|X-Cache-Commit:' "$TMP/h10"

say "10. 缓存与累计统计"
run "curl -sS $CACHE/admin/cache | python3 -m json.tool | sed -n '1,60p'"
run "curl -sS $CACHE/admin/stats | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)[\"stats\"], indent=2, ensure_ascii=False))'"

say "完成。完整断言式自测：python scripts/selftest.py 或 docker compose --profile test run --rm selftest"
