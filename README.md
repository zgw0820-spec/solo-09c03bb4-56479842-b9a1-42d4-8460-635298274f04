# 存储节点配额服务 · 新旧消息队列在线切流（Docker Compose 五容器）

存储节点并发提交空间配额的**预占（reserve）/ 核销（writeoff）/ 释放（release）**请求，
经消息队列异步入账。直接换队列会让新队列抢在同空间旧积压之前入账，导致核销误拒或额度泄漏。
本项目实现了一套带**切流网页控制台**的配额服务，并用「全局递增流水号 + 每空间顺序闸门 +
双队列合并调度 + 排空归零判定」保证在线切流/回退全程有序、零失败、可对账。

## 五个独立容器

| 容器 | 镜像 | 职责 |
|---|---|---|
| `quota-db` | `postgres:16-alpine` | 数据库：6 个预置空间配额、36 条历史流水/会话（首次启动自动初始化） |
| `quota-mq-old` | `redis:7-alpine` | 旧消息队列（Redis List，持久化 AOF） |
| `quota-mq-new` | `redis:7-alpine` | 新消息队列（Redis List，持久化 AOF） |
| `quota-service` | 本地构建 `quota/Dockerfile`（Python 3.12 + psycopg） | 配额 API + 切流网页 + 有序入账 Worker + 迁移监控 + 对账器 |
| `quota-clients` | 本地构建 `clients/Dockerfile`（纯标准库） | 8 线程并发客户端：混合流量、同号重试幂等校验、周期突发积压 |

```
浏览器 ──HTTP:8080──> quota-service ──SQL──> quota-db
                       │  ├─ RESP ──> mq-old (quota:q:old:pending/inflight/dlq)
                       │  └─ RESP ──> mq-new (quota:q:new:pending/inflight/dlq)
quota-clients ──HTTP──> quota-service
（quota-service 可选经 /var/run/docker.sock 启停 quota-mq-old / quota-mq-new）
```

## 快速启动

```bash
docker compose up -d --build
# 查看客户端持续负载日志
docker compose logs -f clients
# 打开切流网页
open http://localhost:8080
```

首次启动会自动：建表 → 写入 6 个预置空间与 36 条历史流水（历史 seq 1..36，
序列校准到 100，新流水从 **101** 起）→ 启动 Worker/监控/对账。

### 一键端到端验收（推荐）

`clients/scenario.py` 会自动执行完整剧本并打印 `59` 项断言：幂等重试、记账规则、
跨队列顺序探针、切往新队列并等待旧队列归零停止、新队列读写、回退并等待新队列归零、
最终三方对账与零失败：

```bash
docker compose run --rm clients python /app/scenario.py
```

也可以在网页上手动操作：点击「⚡ 制造积压（300 并发请求）」→ 观察旧队列积压 →
「➡️ 切往新队列」→ 等待状态变为 `STABLE_NEW`（旧队列归零并显示已停止）→
继续发请求 →「↩️ 回退到旧队列」→ 等待 `STABLE_OLD`。

## 核心正确性设计

1. **全局递增、无碰撞流水号**：`request_seq`（PostgreSQL SEQUENCE）在受理事务内
   `nextval`，与请求行同事务落库；`request_no` 唯一约束保证幂等。
2. **同请求号重试返回原号且不重复入队**：重复请求命中 `request_no` 唯一行，直接返回原
   `seq`；仅当首请求在“落库后、入队前”崩溃（`enqueued_at IS NULL`）时补投。
   受理临界区由服务内 `submit_lock` 串行化，保证每个队列的 RPUSH 顺序与 seq 分配顺序一致。
3. **每空间顺序闸门的双队列合并调度**：Worker 每轮扫描两个队列的全部消息，批量查询
   每个空间 `status='queued'` 的最小 seq；只有当消息 seq 等于其空间当前最小未处理流水时
   才入账，所有可入账候选中取全局最小 seq。因此新队列的高序号消息绝不会越过旧队列中
   同空间低序号积压——切流/回退期间跨队列顺序与单队列完全等价。
4. **记账规则**（一个 DB 事务内对 space/session/request 行加锁）：
   - `reserve`：新会话且 `used + reserved + amount ≤ quota_limit` 才锁额度；
   - `writeoff`：会话处于预占中且实占 `amount ≤ 预占 R` 时，`amount` 转已用、
     整笔 `R` 出预占（余量 `R-amount` 自动退回可用）；
   - `release`：预占中会话整笔 `R` 退回；
   - 其余（超上限、会话已存在、未知/已结清会话、核销超预占等）一律记
     `rejected` 并写明原因，**额度不变**。
5. **迁移状态机与排空归零判定**：
   `STABLE_OLD → CUTOVER_TO_NEW → STABLE_NEW`（回退对称
   `STABLE_NEW/CUTOVER_TO_NEW → ROLLBACK_TO_OLD → STABLE_OLD`）。
   完成必须同时满足：被废弃队列 Redis 积压（pending+inflight）为 0 **且**
   `request_log` 中该队列 `status='queued'` 行数为 0（覆盖“已提交未入队”的在途请求）。
   完成后该队列登记 `stopped`，并在挂载 docker.sock 时尽力 `docker stop` 对应容器；
   反向切换前会尽力 `docker start` 目标队列并等待 PING。
6. **可靠投递与对账**：消息经 pending → inflight → ack；启动时恢复遗留 inflight；
   入账幂等（按 seq 状态加锁跳过重复投递）；失败重试 5 次进 DLQ 并记 `failed`。
   对账同时用「聚合公式」「按 seq 顺序重放会话状态机」「sessions 表聚合」三方核对
   各空间 `used/reserved`，网页与 `GET /api/reconcile` 可查差异。

## HTTP API

基址 `http://localhost:8080`（兼容别名见 `server.py`：`/api/status`、`/api/transactions`
等；字段兼容 `space/spaceId`、`session/sessionId`、`req_no/requestId`、
`quota/value/num` 等别名，动作兼容中英文与常见写法）。

### 提交请求

```bash
curl -s -X POST http://localhost:8080/api/requests \
  -H 'Content-Type: application/json' \
  -d '{"space_id":"space-alpha","session_id":"sess-demo-1",
       "action":"reserve","amount":500,"request_no":"REQ-DEMO-001"}'
# {"ok":true,"seq":101,"request_no":"REQ-DEMO-001","queue":"old","duplicate":false,"status":"queued"}

# 同号重试 -> 同一 seq，duplicate=true，不重复入队
curl -s -X POST http://localhost:8080/api/requests -H 'Content-Type: application/json' \
  -d '{"space_id":"space-alpha","session_id":"sess-demo-1","action":"reserve","amount":500,"request_no":"REQ-DEMO-001"}'

# 核销（实占 ≤ 预占）/ 释放
curl -s -X POST http://localhost:8080/api/requests -H 'Content-Type: application/json' \
  -d '{"space_id":"space-alpha","session_id":"sess-demo-1","action":"writeoff","amount":420,"request_no":"REQ-DEMO-002"}'
curl -s -X POST http://localhost:8080/api/requests -H 'Content-Type: application/json' \
  -d '{"space_id":"space-alpha","session_id":"sess-demo-2","action":"release","amount":0,"request_no":"REQ-DEMO-003"}'
```

查询最终入账结果（`accepted` / `rejected` 含 `reason` / `failed`）：

```bash
curl -s http://localhost:8080/api/requests/REQ-DEMO-002
curl -s http://localhost:8080/api/seq/101
```

### 仪表盘状态（网页每秒轮询同一接口）

```bash
curl -s http://localhost:8080/api/state | jq
# current_queue / migration_state / drain_queue
# queues.old|new: backlog,pending,inflight,dlq,ping,registry_status,db_queued,...
# counters: submitted,queued,accepted,rejected,failed,max_seq,worker_*
# reconcile: ok,diff,spaces[](used,reserved,calc_used,calc_reserved,replay_*,diff,ok)
# events: 切流审计
```

### 按空间 / 流水号查询流水

```bash
curl -s 'http://localhost:8080/api/journal?space_id=space-alpha&limit=50'
curl -s 'http://localhost:8080/api/journal?seq=101'
curl -s 'http://localhost:8080/api/journal?action=writeoff&status=rejected&order=desc'
```

### 切流 / 回退 / 对账

```bash
curl -s -X POST http://localhost:8080/api/switch   -H 'Content-Type: application/json' -d '{"target":"new"}'
curl -s -X POST http://localhost:8080/api/rollback -H 'Content-Type: application/json' -d '{}'
curl -s -X POST http://localhost:8080/api/reconcile
```

状态机冲突（如回退进行中再切新）返回 `409 MIGRATION_CONFLICT`；重复触发返回
`action=noop/already_in_progress`，幂等。

## 旧账归档裁剪与 PGCOPY 验真回装

持续入账下 `request_log` 与已结清会话不断累积，服务提供历史流水的**二进制裁剪与
回装**：采用无 OID 的 PostgreSQL 二进制 COPY（PGCOPY），按 seq 升序编码 `request_log`
自 `seq` 至 `reason` 的**前十列**（魔数 `PGCOPY\n\377\r\n\0` + flags/扩展区双 0；
列数与字段长度前缀小端、int8 载荷大端、文本为 UTF-8；文件尾以 int16=-1 结束）。

### 裁剪规则（`POST /api/archive/trim`，body `{"cutoff_seq": N}`）

- 截止号范围内存在 `queued` 流水 → **拒绝裁剪并回报该流水号**
  （`409 QUEUED_IN_RANGE`，`conflict_seq` 为最小未入账号）；
- 只导出并裁掉截止号内**已结清会话的成套记录**（reserve+writeoff/release 及同会话
  拒绝流水）与**孤立拒绝流水**；未结清会话（`sessions.status='reserved'`）及其预占、
  落在截止号之外的同会话流水一律保留（部分裁剪不成套绝不拆会话）；
- 已裁请求号写入 `request_tombstone` 墓碑：**同请求号重试仍返回原 seq、原队列，
  且绝不重新入队**；
- 每空间聚合写入 `ledger_archive_summary`，作为对账与按序重放的初始态；
  终态会话行随成套记录删除，**空间余额永不修改**。
- 默认返回二进制文件流下载；加 `?download=0` 返回 JSON（含 `data_base64` 与统计）。

### 回装规则（`POST /api/archive/restore`）

支持三种载体：`application/octet-stream` 原样二进制上传、JSON `{"sample":"名称"}`
选择内置样本、JSON `{"data_base64":"..."}`。流程为「单遍流式验真 → TEMP 暂存表
冲突联查 → 单事务回装」：

- 格式畸形（坏魔数/坏头、字段越界/虚报超长、列数或 UTF-8 非法、断尾、缺结束标、
  尾随字节）返回 `400 BAD_PGCOPY` 并带**字节偏移 `offset`**；
- 预占结算失配（结算缺预占、多笔预占/结算、`lock_amount` 与预占 R 不符）、
  seq 非升序、包内重复等返回 `400` 及原因与冲突号；
- 与现存 `request_log`/墓碑/会话冲突返回 `409` 及**冲突号 `conflict_seq`**；
- 任何失败整体回滚，**服务存活且账本不变**；解析内存不随行数或声明长度增长
  （声明长度先做边界校验，巨字段/虚报长度即时拒绝）；
- 合法包回装后记录恢复可查、终态会话重建、墓碑撤销、序列校准到高于现存最大 seq；
  **整包重复回装幂等**（已存在且一致的行跳过，0 行变更即 no-op）。

### 内置样本与状态查询

`quota/quota/samples/` 随镜像发布 1 个合法包与 11 个坏包（由
`scripts/gen_archive_samples.py` 生成）：

```bash
curl -s http://localhost:8080/api/archive                 # 墓碑/归档聚合/最近操作/样本列表
curl -s http://localhost:8080/api/archive/samples | jq    # 样本清单
# 裁剪并下载
curl -s -X POST http://localhost:8080/api/archive/trim \
  -H 'Content-Type: application/json' -d '{"cutoff_seq":36}' -o arc-36.pgcopy
# 上传回装
curl -s -X POST http://localhost:8080/api/archive/restore \
  -H 'Content-Type: application/octet-stream' --data-binary @arc-36.pgcopy
# 选用内置坏样本（返回字节偏移，账本不变）
curl -s -X POST http://localhost:8080/api/archive/restore \
  -H 'Content-Type: application/json' -d '{"sample":"bad_truncated.pgcopy"}'
```

网页控制台「🗄️ 旧账归档裁剪 / PGCOPY 验真回装」面板支持输入截止号裁剪下载、
下拉选择样本或选择本地 `.pgcopy` 上传回装，并展示每空间归档聚合与操作审计。

## 网页控制台

`http://localhost:8080/` 单文件零依赖页面，提供：

- 六张指标卡：**当前队列、切流状态、旧队列积压、新队列积压、失败数、对账差异**；
- 切流/回退按钮（按状态自动启用/禁用）、排空进度条与四步流程指示、审计事件流；
- 两队列明细（pending/inflight/dlq、库内 queued、累计接受/拒绝/失败、PING、停止状态）；
- 各空间配额/已用/预占/可用/重算值/差异表，点击行即按空间查询；
- 按空间号、流水号、请求号、动作、状态查询流水；
- 内置测试表单与「制造积压 300 并发」按钮；1 秒自动刷新。

## 预置数据

| 空间 | 上限 | 历史已用 | 历史预占 | 说明 |
|---|---:|---:|---:|---|
| space-alpha | 10000 | 1500 | 6500 | 含超上限拒绝、核销超预占拒绝 |
| space-beta | 5000 | 4500 | 0 | 核销退余量 500 |
| space-gamma | 20000 | 7000 | 0 | 多会话生命周期 |
| space-delta | 1000 | 600 | 0 | 上限边界拒绝 |
| space-epsilon | 8000 | 3500 | 0 | 一次超预占核销被拒后足额核销 |
| space-zeta | 50000 | 7999 | 0 | 核销 7999 退 1 |
| space-scenario | 1000000 | 0 | 0 | 内置验收脚本专用 |

历史流水 `HIST-001..HIST-036` 覆盖 reserve/writeoff/release 与各类拒绝，余额由
`db/init/02_seed.sql` 用与入账相同的公式聚合重算，启动即对账一致。

## 本地无 Docker 验证（开发用）

`scripts/local_e2e.py` 用内嵌 PostgreSQL 16（pgserver）+ 本机解压的真实 Redis 7 二进制
启动真实服务进程（自研 RESP 客户端直连），再跑 `clients/scenario.py` 与 25s 并发浸泡：

```bash
python3 -m venv .venv && .venv/bin/pip install 'psycopg[binary]' pgserver
/workspace/.venv/bin/python -I scripts/local_e2e.py
# 结果：scenario 59/59 通过、浸泡 0 HTTP 错误/0 幂等不一致、最终 diff=0 failed=0
```

无 Redis 环境下可改用内存队列跑两套等价验证（内嵌 PostgreSQL + 真实服务进程）：

```bash
python3 -I scripts/local_regression_e2e.py   # 切流/入账/幂等/对账回归
python3 -I scripts/local_archive_e2e.py      # 归档裁剪/坏包拒绝/回装幂等/并发零失败
# 重新生成内置样本（合法包 + 11 类坏包）
python3 scripts/gen_archive_samples.py
```

## 目录结构

```
docker-compose.yml          # 五容器编排
db/init/01_schema.sql       # 表/序列/约束/触发器（含归档三表）
db/init/02_seed.sql         # 预置配额 + 36 条历史流水 + 历史会话 + 余额重算
db/init/03_archive_migration.sql  # 老库幂等迁移：归档设施补建
quota/Dockerfile            # 配额服务镜像
quota/requirements.txt      # 仅 psycopg[binary]（RESP 为标准库自研）
quota/quota/
  config.py                 # 环境配置
  db.py                     # psycopg 连接/事务
  queue.py                  # MessageQueue 抽象 + Redis RESP 客户端 + MemoryQueue
  accounting.py             # 预占/核销/释放规则与行锁
  worker.py                 # 双队列每空间 seq 闸门有序调度、重试/死信/恢复
  migration.py              # 切流状态机、排空归零监控、队列启停
  reconcile.py              # 聚合 + 顺序重放 + 会话表三方对账（含归档初始态）
  pgcopy.py                 # 无 OID PGCOPY 二进制流式编解码（常量内存、偏移报错）
  archive.py                # 裁剪成套性/墓碑/归档聚合 + 验真回装/冲突联查/幂等
  dockerctl.py              # docker.sock 尽力启停 MQ 容器
  service.py                # 受理/幂等/墓碑重试/查询/状态聚合/归档入口
  server.py                 stdlib HTTP API + 静态网页 + 二进制上传下载
  samples/*.pgcopy          # 1 合法 + 11 坏包内置验真样本
  web/index.html            # 切流 + 归档回装控制台（单文件）
  main.py                   # 入口
clients/Dockerfile
clients/client.py           # 并发负载生成器（标准库）
clients/scenario.py         # 端到端验收剧本（59 项断言）
scripts/local_e2e.py        # 无 Docker 本地全链路验证（真实 Redis）
scripts/local_archive_e2e.py    # 归档裁剪/验真回装全链路验证（内嵌 PG + 内存队列）
scripts/local_regression_e2e.py # 既有切流/入账功能回归验证
scripts/gen_archive_samples.py  # 重新生成内置 PGCOPY 样本
```

## 运维说明

- 数据持久化在卷 `pg-data / mq-old-data / mq-new-data`；
  `docker compose down` 保留，`docker compose down -v` 清空（重新初始化种子）。
  归档墓碑与每空间归档聚合保存在数据库卷内；裁剪出的 PGCOPY 经 HTTP 流式下载，
  由调用方自行留存，回装时再上传。
- 迁移完成时服务会把被废弃队列标记 `stopped`；若挂载了 `/var/run/docker.sock`
  （compose 已默认挂载），还会执行 `docker stop quota-mq-<old|new>`。回退/再次切换前
  会自动 `docker start` 目标队列。无 socket 环境下降级为应用层下线，不影响正确性。
- 若宿主 8080 端口被占用，修改 compose 中 `quota.ports` 左侧映射即可。
