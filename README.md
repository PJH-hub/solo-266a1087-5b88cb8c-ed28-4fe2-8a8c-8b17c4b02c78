# GSB 视频进度条 Range 边缘缓存（aiohttp）

剪辑工位反复拖动视频进度条时，同一文件的字节区间会被重复请求。本项目实现一个
基于 **aiohttp** 的边缘缓存 API：客户端带**强 ETag** 和**单段闭区间
`Range: bytes=lo-hi`** 取片；缓存按 **`(文件名, 强 ETag)`** 区分版本，用稀疏
区间表只补缺失字节，支持逐段补取与带预算的合并回源；源站可在两次补取之间切换
同名文件版本或注入失败/核对缺陷。任一段回源失败或校验不符，整次请求报错、本次
补片不入缓存，旧缓存继续可用。响应头/体附带**实际回源请求数**与**接收正文总
字节数**。

## 1. 架构

```
剪辑工位 / 示例客户端 (examples/api_example.py, curl)
   │  GET /cache/{file}
   │  Range: bytes=lo-hi            （单段闭区间，必填）
   │  If-Match: "<strong-sha256>"  （钉住版本，必填；X-ETag / ?etag= 亦可）
   │  X-Fetch-Strategy: segments|merge
   │  X-Merge-Budget: <bytes>
   ▼
┌─────────────────────────────── cache-api (aiohttp, :8080) ───────────────────────┐
│  CacheStore  key=(file, etag)                                                     │
│   └─ 稀疏 bytearray + 已提交闭区间 extents（按 ETag 隔离版本）                    │
│  1. 解析/校验请求  2. 计算 [lo,hi] 内 missing runs                                │
│  3a. segments：每个缺失运行一个精确 Range                                         │
│  3b. merge：贪心合并缺失运行，跨越的已缓存缝隙计入 overfetch，且 ≤ budget          │
│  4. OriginClient 逐段回源并严格校验 206 / ETag / Content-Range / 实收长度         │
│  5. 全部通过后 commit_all 原子提交；任一失败 → 502，不提交，旧缓存不动             │
│  6. 返回 206 + 精确字节 + X-Origin-Requests / X-Origin-Bytes / X-Cache-Status … │
└──────────────────────────────────────┬───────────────────────────────────────────┘
                                       │  GET /files/{file}/raw  Range: bytes=…
                                       ▼
┌─────────────────────────────── origin (aiohttp, :8081) ──────────────────────────┐
│  内存目录：clip.mp4=v1/v2（同尺寸不同字节/ETag）、trailer.mp4=v1                 │
│  严格 206 + 强 ETag(sha256 全文) + Content-Range: bytes lo-hi/total              │
│  控制面：切换同名版本（立即 / 第 N 个 Range 请求后脚本触发）、注入 5 类故障、    │
│          请求日志、状态快照、重置                                                 │
└──────────────────────────────────────────────────────────────────────────────────┘
```

两个服务都在同一个 Docker Compose 栈中；源站控制面是为确定性自测提供的“可模拟
换版/失败的本地 HTTP 源”，生产中可把 `OriginClient` 的 base URL 指向真实源站。

## 2. 目录结构

```
app/
  interval.py        闭区间解析、稀疏覆盖/缺失运行、合并预算规划（纯函数）
  cache_store.py     按 (file, etag) 的稀疏缓存、per-key 锁、原子提交/淘汰
  origin_client.py   回源段客户端：206/ETag/Content-Range/正文长度四项严格核对
  origin_server.py   本地 HTTP 源：版本目录 + 换版/故障注入控制面
  cache_api.py       aiohttp 缓存 API 主端点与管理端点、指标
  metrics.py         进程内计数（请求/命中/回源次数/回源字节/节省比例）
  scenario.py        62 项断言的端到端场景（示例与自测共用）
examples/
  api_example.py     可运行的 API 示例（断言式剧情，退出码反映成败）
  concurrency_example.py 并发客户端 + DELETE 与在途补片交错的断言式示例
  curl_walkthrough.sh  curl 逐步演示脚本
scripts/
  selftest.py        一键自测：16 项核心逻辑 + 62 项端到端，进程内起双服务
  run_local.sh       不起 Docker，直接在本机启动 origin + cache
tests/               pytest 单元/集成测试（53 项，含并发单回源、清除竞态与响应拼接）
Dockerfile           python:3.11-slim 镜像（非 root 运行）
docker-compose.yml   origin / cache / demo(profile) / selftest(profile)
requirements.txt     aiohttp
```

## 3. 用 Docker Compose 启动

```bash
# 构建并启动 origin(:8081) 与 cache-api(:8080)，仅绑定 127.0.0.1
docker compose up --build

# 另开终端：运行可运行的 API 示例（容器内访问 compose 网络）
docker compose --profile demo run --rm demo

# 并发示例（并发拖动窗口 + DELETE 与在途首次回源/部分命中交错）
docker compose --profile demo run --rm concurrency

# 运行完整自测（容器内自起进程内双服务，不依赖已启动的服务）
docker compose --profile test run --rm selftest

# 或在宿主机用 curl 走一遍（端口已映射到 127.0.0.1）
bash examples/curl_walkthrough.sh
```

健康检查：`curl http://127.0.0.1:8080/healthz`、`curl http://127.0.0.1:8081/healthz`。

> 本任务的验证环境没有 Docker 守护进程（无 `docker`/`podman`、无
> `/var/run/docker.sock`），因此 Compose 未在该沙箱内实际执行；但镜像的启动
> 命令与代码入口已用同一 Python 3.11 + aiohttp 3.14 环境在宿主机直接跑通
> （见第 7 节验证记录），`docker-compose.yml` 已通过 YAML 解析校验。

## 4. 本机直接运行（无 Docker）

```bash
python3 -m pip install --user -r requirements.txt   # 只需 aiohttp
bash scripts/run_local.sh                           # 起 8081 源站 + 8080 缓存
# 另一个终端：
python3 examples/api_example.py                     # 默认指向 127.0.0.1:8081/8080
python3 examples/concurrency_example.py             # 并发 + 清除竞态示例
bash examples/curl_walkthrough.sh
python3 scripts/selftest.py                         # 全自动自测（随机端口）
python3 -m pytest tests/ -q                         # 53 项测试
```

## 5. API 契约

### 5.1 取片：`GET /cache/{file}`

请求：

| 元素 | 说明 |
| --- | --- |
| `Range` | **必须**是且仅是一个闭区间 `bytes=lo-hi`（`lo<=hi`）；开区间、后缀、多段列表一律 400 |
| `If-Match` | **必须**携带强 ETag，如 `If-Match: "e890…f617"`；也接受 `X-ETag` 或 `?etag=`；裸 hex 会规范化为带引号形式；`W/"…"` 弱校验器拒绝（400） |
| `X-Fetch-Strategy` / `strategy` | `segments`（默认，每个缺失运行一个精确回源段，零多取）或 `merge` |
| `X-Merge-Budget` / `merge_budget` | 合并回源允许多取的**已缓存字节预算**（非负整数，默认 0）。规划器保证实际多取 `≤ budget` |

成功响应 `206`：

- 标准头：`ETag`（钉选的强 ETag）、`Content-Range: bytes lo-hi/<total>`、
  `Accept-Ranges: bytes`、`Content-Length`（aiohttp 自动），正文恰为请求区间字节；
- 观测头：
  - `X-Cache-Status` / `X-Cache`：`HIT`（区间全部命中，0 回源）、
    `PARTIAL`（部分字节来自缓存）、`MISS`（区间内无缓存字节）；
  - `X-Origin-Requests`：本次请求实际发出的源站 HTTP 请求数（失败的尝试也计数）；
  - `X-Origin-Bytes`：本次从源站接收的响应正文总字节数（含失败响应体）；
  - `X-Merge-Overfetch-Bytes`：合并跨度中额外取回的已缓存字节数；
  - `X-Cached-Requested-Bytes`：请求区间内由缓存满足的字节数；
  - `X-Cache-Commit`：本次补片的写回结果。`committed`（正常写入缓存）、
    `not-needed`（完整命中，无需写回）、`skipped-evicted`（补片期间目标键被
    `DELETE /admin/cache` 清除，响应仍返回校验过的字节，但不写回被清缓存）。

失败响应 `502`（源站错误/核对不符/提交失败），JSON 体示例：

```json
{
  "error": "backfill_failed",
  "committed": false,
  "file": "clip.mp4",
  "etag": "\"e890…\"",
  "range": "bytes=0-9999",
  "strategy": "segments",
  "merge_budget": 0,
  "planned_segments": ["bytes=0-3999", "bytes=5000-9999"],
  "failed_segment": {
    "index": 1,
    "range": "bytes=5000-9999",
    "reason": "etag_mismatch",
    "expected_etag": "\"e890…v1\"",
    "actual_etag": "\"d729…v2\"",
    "origin_status": 206,
    "received_bytes": 5000
  },
  "origin_requests": 2,
  "origin_bytes": 9000
}
```

`reason` 取值：`unexpected_status_<code>`、`content_range_missing_or_malformed`、
`content_range_mismatch`、`content_range_total_mismatch`、`etag_missing`、
`etag_mismatch`、`etag_weak_or_malformed`、`body_length_mismatch`、
`origin_network_error` 等。错误响应同样带 `X-Origin-Requests` / `X-Origin-Bytes`
头。协议类错误（缺 Range/ETag、区间非法、策略/预算非法）返回 `400` 且
`X-Origin-Requests: 0`；区间超出已知总尺寸返回 `416`。

### 5.2 缓存管理与统计

- `GET /admin/stats`：累计计数 + 每个缓存键的稀疏区间快照；
- `GET /admin/cache`：缓存条目（`file/etag/total_size/covered_bytes/extents/complete`）；
- `DELETE /admin/cache/{file}?etag="…"`：淘汰单键或该文件全部 ETag。**清除与
  在途补片是安全的**：清除会写入墓碑（generation），即使目标键从未入过缓存
  （首次回源尚未返回）也生效；清除前已开始补片的请求只要源站校验通过，仍会
  返回 `Range` 指定的正确字节（缓存部分取自清除前的快照，不再回读已删条目，
  因此不会出现零字节填充），并按原合并预算/实际回源次数与字节数报告；但该次
  补片**不会写回被清缓存**（`X-Cache-Commit: skipped-evicted`），随后首次取片
  按冷缓存回源。只清某个 ETag 时其他 ETag 的条目与在途补片不受影响。
- `POST /admin/reset?cache=true&stats=true`：清空缓存与/或计数（同样以全局
  generation 阻止在途补片写回）。
- `GET /healthz`、`GET /`：健康检查与路由说明。

### 5.3 源站与故障/换版控制面（本地测试源）

- `GET /files/{file}/versions`：版本清单（version/size/强 ETag/活动版本）；
- `GET /files/{file}/raw`：严格 Range 源（闭区间 → `206` + `Content-Range` +
  强 ETag；无 Range → `200` 全文；不可满足 → `416`）；
- `POST /control/version/{file}`，体 `{"version":"v2"}`：**立即切换**同名文件版本；
- `POST /control/script`，体
  `{"actions":[{"file":"clip.mp4","version":"v2","after_requests":1}]}`：
  在该文件第 N 个 Range 请求处理完成后切换——保证换版发生在两次补取段之间；
- `POST /control/fail`，体
  `{"mode":"http500|bad_status|bad_range|short_body|bad_etag",
   "times":1,"skip":0,"file":"clip.mp4"?}`：对接下来的匹配 Range 请求注入故障
  （`skip` 可让前若干段放行、只杀第 N 段）；
- `POST /control/hold`，体 `{"times":1,"skip":0,"file":"clip.mp4"?}` +
  `POST /control/release`（`GET /control/hold` 查状态）：让匹配的 Range 请求
  停在“已算出响应、尚未发送”处，供测试确定性地在补片进行中执行
  `DELETE /admin/cache`；
- `GET /control/state`、`GET /control/requests`：状态与逐请求日志（可独立核对
  缓存声称的回源 Range/次数）；`POST /control/reset`：清除注入/脚本/日志并回到
  各文件首个版本。

## 6. 补取与原子性算法

1. 缓存键为 `(file, canonical_strong_etag)`；条目保存 `total_size`、合并后的
   不相交闭区间 `extents` 和定长 `bytearray`（首段 206 的 `Content-Range` 给出
   总尺寸后分配）。
2. 对请求 `[A,B]` 求未覆盖运行 `missing_runs`；为空即 **HIT**，直接切片返回。
3. 规划回源段：
   - `segments`：每个缺失运行原样一个闭区间请求，**零多取**；
   - `merge`：从左到右尝试合并相邻缺失运行；合并跨越的缝隙全部是已缓存字节，
     缝隙代价 `next.lo - group_hi - 1` 计入累计 overfetch，仅当
     `累计 overfetch + 缝隙 ≤ budget` 才合并。随机性质测试（5000 组）验证
     overfetch 恒不超过预算且计数一致。
4. 每个回源段都要求 `206`，并核对：ETag 与客户端钉选值强相等；
   `Content-Range` 的 `lo-hi` 与请求完全一致、total 与前段一致；
   `len(正文)==hi-lo+1`。
5. **全部段成功且核对通过后**才 `commit_all`（先整批校验长度/total，再写入）；
   任一段失败即返回 502，本批字节不落盘、extents 不变。per-key `asyncio.Lock`
   串行化同一 `(file,etag)` 的整个“规划→回源→提交”，并发相同请求只有一次
   回源，其余等待者命中已提交缓存。
6. 换版场景下，第二段 206 携带新版本 ETag → `etag_mismatch`，整次中止；旧 ETag
   条目的 extents 保持原样，可继续 HIT；客户端从源站版本清单拿到新 ETag 后
   重试同一窗口即成功，且新旧 ETag 缓存互不覆盖。
7. **清除（eviction）与在途补片的交错**：`CacheStore` 为每个键维护
   `(global, file, key)` 三代 generation。请求在规划补片前记录令牌；`DELETE`
   （无论目标键是否已有条目）都会递增对应代，`commit_all` 提交前复核令牌，
   不一致则抛 `CacheEvictedError` 且**不写任何字节**。因为清除没有删除锁对象
   （避免在途请求与新请求各持一把锁并发执行），且响应正文由“清除前缓存的
   快照 + 本次校验通过的源站字节”拼接，而非回读可能已被删除/重建的条目，
   所以在途请求既不会返回零填充，也不会把已清字节重新写回。

## 7. 验证记录（本仓库在交付环境实际执行）

执行环境：Debian 12、Python 3.11.2、aiohttp 3.14.5、pytest 9.2.0（用户态安装，
无 Docker 守护进程）。

| 验证 | 命令 | 结果 |
| --- | --- | --- |
| 核心逻辑 + 端到端自测（进程内双服务，120KB 夹具，随机端口） | `python3 scripts/selftest.py` | 退出码 0；**核心 16/16、场景 62/62 全部 PASS** |
| pytest 全套（单元 + 集成 + 全场景 + 并发 + 清除竞态 + 拼接） | `python3 -m pytest tests/ -q` | **53 passed** |
| 真实 TCP 双服务（默认 1MiB clip）跑断言式示例 | `python3 examples/api_example.py --origin 127.0.0.1:8081 --cache 127.0.0.1:8080` | 退出码 0；**62/62 PASS，`EXAMPLE OK`** |
| curl 逐步演示 | `bash examples/curl_walkthrough.sh` | 退出码 0；关键输出见下 |
| 并发示例（真实 TCP 双服务，1MiB clip） | `python3 examples/concurrency_example.py` | 退出码 0；**27/27 PASS，`CONCURRENCY EXAMPLE OK`** |
| 语法/打包 | `python3 -m compileall app examples scripts tests`；PyYAML 解析 compose | 全部通过；5 个服务定义解析正常 |

要求的三个重点自测均有对应断言且通过（`/tmp/selftest.log` 为完整日志）：
- **部分命中**：冷取 `[0,1999]` → `MISS`/回源 1 次/2000B；重叠取
  `[1000,2999]` → `PARTIAL`/仅回源 `bytes=2000-2999`/1000B；再取
  `[0,2999]` → `HIT`/0 回源；源站日志核对 Range 序列精确一致；返回字节与
  源站全文 oracle 逐段相等。
- **换版中断**：预热 e1 的 `[4000,4999]`；脚本在大请求第一段
  `[0,3999]` 完成后把 `clip.mp4` 切到 v2；第二段 `[5000,9999]` 返回 e2 →
  `502 etag_mismatch`（expected=e1 actual=e2），响应
  `X-Origin-Requests: 2`、`X-Origin-Bytes: 9000`（4000+5000）；缓存中 e1
  仍只有 `[[4000,4999]]`、无 e2 条目；随后 e1 同区间 HIT 且字节为 v1；用
  e2 重试 `[0,9999]` → 206/1 次回源/10000B/v2 字节正确，重复请求 HIT 零回源；
  切回 v1 后 e1 缓存可继续补全为 `PARTIAL`（2 段、9000B），三键
  `clip/e1、clip/e2、trailer/t1` 共存。
- **失败与重试**：注入 `http500` → 502 `unexpected_status_500`、计数 1、
  缓存为空；清除后重试成功。`bad_etag/bad_range/short_body` 三类核对不符
  分别得到 `etag_mismatch / content_range_mismatch / body_length_mismatch`
  （short_body 实测期望 500B 实收 463B）且均不入缓存；`skip=1` 让第二段
  失败时，已成功的第一段也不提交，原预置区间完好并可 HIT。合并预算：
  缝隙 1000B、预算 500 → 拆 2 段/多取 0；预算 1000 → 1 个合并请求/实收
  4000B/`X-Merge-Overfetch-Bytes: 1000`，且 5000 组随机规划用例满足预算不变量。
- **清除与在途补片/首次回源交错**（`tests/test_eviction_races.py` 与场景
  第 10 节；用源站 `/control/hold` 把回源响应停在发送前，确定性触发交错）：
  - *首次回源尚未入缓存即清除*：`DELETE ?etag=e1` 返回 `removed_keys: 0` 但
    墓碑生效；被清除前已开始的补片仍返回 206、`Content-Range` 正确、
    `X-Origin-Requests: 1`、`X-Origin-Bytes: 4000`、字节与源站 oracle 相等，
    `X-Cache-Commit: skipped-evicted`；缓存仍为空；随后同一请求按冷缓存回源
    （MISS/1 次/4000B/`committed`）。
  - *部分命中补片进行中清除整个文件*：已缓存 4000B + 回源 6000B 拼出
    `bytes 0-9999` 的完整正确正文（`X-Cached-Requested-Bytes: 4000`、
    `PARTIAL`、无零字节填充），但整次不写回（缓存为空），随后冷缓存 10000B。
  - *合并预算交错*：合并跨度 `bytes=3000-6999`（含已缓存 1000B 缝隙）期间
    清除，响应仍然 `X-Merge-Overfetch-Bytes: 1000 ≤ budget`、
    `X-Origin-Requests: 1`、`X-Origin-Bytes: 4000`（含重取的 1000B 已缓存
    字节），字节正确且未写回。
  - *只清一个 ETag*：在途 e1 补片返回正确字节且不写回，e2 条目保留并继续
    `HIT`/0 回源；源站日志确认合并只发了一次 `bytes=3000-6999`。
  - 反向对照：把 `commit_all` 的令牌复核与 `evict` 的墓碑临时还原为旧逻辑
    （负向实验，未入库），同样的交错会复现“重建条目 + 零填充”，如 4000B
    缓存前缀被填成 4000 个 `\x00`。修复后该现象消失。

curl 走查的关键真实响应（节选）：

```
HTTP/1.1 206 Partial Content
ETag: "e890f288…f617"
Content-Range: bytes 0-1999/1048576
X-Origin-Requests: 1
X-Origin-Bytes: 2000
X-Cache-Status: MISS

HTTP/1.1 206 Partial Content            # 重叠窗口
X-Cache-Status: PARTIAL
X-Origin-Requests: 1
X-Origin-Bytes: 1000

HTTP/1.1 206 Partial Content            # 回头拖动
X-Cache-Status: HIT
X-Origin-Requests: 0
X-Origin-Bytes: 0

HTTP/1.1 502 Bad Gateway               # 注入 http500 后
X-Origin-Requests: 1
X-Origin-Bytes: 52
{"error":"backfill_failed","committed":false,
 "failed_segment":{"reason":"unexpected_status_500", …}}

HTTP/1.1 502 Bad Gateway               # 两段之间换版
X-Origin-Requests: 2
X-Origin-Bytes: 9000
{"failed_segment":{"index":1,"range":"bytes=5000-9999",
 "reason":"etag_mismatch",
 "expected_etag":"\"e890…v1\"","actual_etag":"\"d729…v2\""}}
```

并发测试：5 个相同冷区间请求并发，per-key 锁下源站只收到 1 次 Range、
5 个客户端得到完全相同的 4000B。另有并发拖动示例（不同/重叠窗口一次并发，
断言每个 206 精确且去重有效）；同一键“先到的首次回源被 hold、后到的请求排队
等待”的交错也被覆盖：被清除前开始的那个请求返回正确字节但不写回
（`skipped-evicted`），而 DELETE 之后才拿到锁的等待者按冷缓存正常回源并提交。

## 8. 完成内容与未完成项

**已完成**

- aiohttp 缓存 API：强 ETag + 单段闭区间 Range 契约、按 `(文件, ETag)` 的
  稀疏区间缓存、HIT/PARTIAL/MISS 判定与精确字节返回；
- 逐段补取与带硬预算的合并回源规划（预算保证 + 随机性质测试）；
- 回源段强制 206 并核对 ETag / Content-Range / 实收长度 / total 一致性；
- 整次失败原子性（不提交本批）、旧缓存可用、失败计数与字节数（含失败尝试）
  通过响应头和 JSON 体返回；
- **清除（DELETE）与在途补片的并发安全**：generation 墓碑覆盖“尚未入缓存的
  首次回源”；清除前已开始的补片在源站校验通过后仍返回正确的 Range 字节、
  遵守原合并预算并报告实际回源次数/字节数；该次补片不写回被清缓存，随后
  首次取片为冷缓存回源；响应由“清除前缓存快照 + 已校验源站字节”拼接，
  杜绝零字节填充；只清单个 ETag 时其他版本照常命中（含在途补片）；
- 本地 HTTP 源：同名文件 v1/v2（真实 sha256 强 ETag、1MiB 确定性视频字节）、
  立即换版与“第 N 段后脚本换版”、5 类故障注入、请求日志与控制 API，
  以及用于确定性触发清除竞态的 `/control/hold` + `/control/release`；
- Dockerfile + `docker-compose.yml`（origin/cache + demo/selftest profile、
  健康检查、非 root 用户、仅绑定回环端口）；
- 可运行示例（断言式 `api_example.py` + `curl_walkthrough.sh` + `run_local.sh`）；
- 16 项核心检查、62 项端到端断言、53 项 pytest，全部通过；真实 TCP 双服务
  与 curl 走查均已实际执行验证。

**未完成 / 限制**

- 本沙箱没有 Docker 守护进程，未实际执行 `docker compose build/up`；Compose
  文件与 Dockerfile 已做语法/结构校验，且其中的 Python 入口已在同版本
  Python+aiohttp 下直接跑通。建议在有 Docker 的环境执行
  `docker compose up --build` 与 `docker compose --profile demo run --rm demo`
  做最终确认。
- 缓存为进程内存态（边缘节点语义），重启清空；未实现磁盘持久化、LRU 容量
  淘汰与多副本共享缓存（当前已有按 key 的手动淘汰/重置管理接口）。
- 源站是带控制面的模拟源（确定性伪视频字节），未接真实视频文件/对象存储；
  接入真实源时只需让 `OriginClient` 指向其 Range 端点，并保证其 ETag 为强
  校验器且 Range 严格返回 206。
- 未做 HTTPS/鉴权与压测调优；当前 per-key 串行锁保证正确性与并发去重，
  高并发下不同 key 仍并行，同 key 是串行补取（等待者命中已提交结果）。
