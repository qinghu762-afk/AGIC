# 架构

## 1. 角色

| 角色 | 职责 | 状态 |
|---|---|---|
| coordinator | 队列、注册表、租约、事件、指标 | 唯一事实源，写 append-only journal |
| worker | 执行 agent、建 worktree、回传 | 无状态（身份存在本地 `worker.json`） |
| client | 建任务、看进度 | 可以是 Vibe Kanban 后端、CI、脚本 |

coordinator 从不主动连接 worker。所有交互由 worker 发起。

## 2. 任务状态机

```
            create
              │
              ▼
          ┌────────┐  lease   ┌────────┐  complete(ok)   ┌───────────┐
          │ queued │─────────▶│ leased │────────────────▶│ succeeded │
          └────────┘          └────────┘                 └───────────┘
              ▲                    │
              │                    │ complete(fail)
              │  lease expired     ▼
              │  attempts < max  ┌────────┐
              └──────────────────│ failed │
                                 └────────┘
   lease expired & attempts ≥ max
              │
              ▼
          ┌──────┐
          │ dead │  （死信，需人工处理或重新入队）
          └──────┘
```

`canceled` 由管理员从 `queued` / `leased` 直接终结。

关键点：**只有 `queued` 可以被领取**。`leased` 状态下 coordinator 不认为任务在跑，只认为「某个 worker 在某个时间窗内持有它」。

## 3. 租约与 fencing

租约解决两个不同的问题：

1. **worker 挂了怎么办** → 租约到期，任务回到 `queued`，`attempts += 1`。
2. **worker 假死（网络分区后复活）怎么办** → 用 fencing token 拒绝它的迟到上报。

每次派发时 `leaseSeq` 自增，租约 ID 为 `<jobId>#<leaseSeq>`。任何写操作（`renew` / `events` / `complete`）都必须带上当前 `leaseId`：

```
worker A: lease#1 (TTL 60s) ──✗ 网络分区 90s ──▶ 迟到上报
coordinator: 租约在 60s 到期 → 重排 → worker B 拿到 lease#2
coordinator: A 带 lease#1 上报 → 409 LEASE_STALE
```

这条规则让「至少一次投递」变成**可安全重试的执行**：重复执行可能发生（代价是浪费一次 agent 调用），但结果不会被旧 worker 覆盖。

幂等仅用于**完成上报的重放**：同一 `(status, exitCode, summary, diffstat, artifacts)` 的二次提交返回 `idempotent: true`，不产生新状态。

### 租约时长怎么定

```
TTL ≥ 3 × renewInterval
renewInterval = max(1s, TTL / 3)
```

worker 在 `TTL/3` 时续租，因此容忍一次续租失败。TTL 太短会在 agent 启动慢时误判；太长会让崩溃后的等待变久。默认 60s，实践中 30–120s 都合理。

## 4. 调度

派发是一个纯函数：给定 worker 能力与任务需求，返回是否可领。

```
eligible(worker, job) =
     worker.online
  ∧  worker.inflight < worker.slots
  ∧  job.spec.agent ∈ worker.agents
  ∧  (job.requires.platform = ∅ ∨ = worker.platform)
  ∧  ∀ (k,v) ∈ job.requires.labels: worker.labels[k] = v
```

同能力下按 `createdAt` FIFO。没有优先级队列——优先级在 kanban 层就该解决，塞进调度器会让可预测性变差。

`inflight` 是运行时计数：领取时 +1，完成/租约过期时 −1。coordinator 重启后从活跃租约重建，所以不会因为重启而超发。

## 5. 持久化

单个追加日志 `journal.jsonl`，每行一条记录：

```
{seq, at, op, data}
op ∈ {worker.register, job.create, job.lease, job.renew, job.event,
      job.complete, job.requeue, job.dead, snapshot}
```

每次 append 后 `fsync`。重启时顺序重放，得到与崩溃前一致的内存状态。

为什么不直接上 SQLite：需要原生依赖，而本层的写入量是「每任务几十到几百条」，追加日志足够；而且日志天然可审计、可 diff、可复制到另一台机器做冷备。

`--compact` 会把当前状态写成 `snapshot.json` 并截断日志。建议在任务量上万后按需执行。

## 6. 故障矩阵

| 故障 | 表现 | 恢复 |
|---|---|---|
| worker 进程崩溃 | 停止心跳；租约到期 | 任务重排到其他 worker；本机 worktree 残留，需清理 |
| worker 网络分区 | 心跳失败、续租失败 | 租约到期重排；旧 worker 上报被 fencing 拒绝 |
| coordinator 崩溃 | 所有 worker 请求失败 | 重启重放日志；worker 自动重连（指数退避） |
| coordinator 磁盘满 | append 抛错 | 请求返回 500，任务状态停留原处，不产生半个状态 |
| agent 卡死 | 无输出 | 任务级 `timeoutMs` 到期，杀进程树，报 `failure` |
| 同一任务重复领取 | 两个 worker 都在跑 | 不可能：领取是同步的，`leaseSeq` 保证唯一持有者 |

## 7. 安全边界

- 两级令牌：`joinToken`（管理员，注册与建任务）+ 每 worker 独立 `token`（只能操作自己的租约相关接口）。
- 令牌以 SHA-256 存库，内存比对用 `timingSafeEqual`。
- 请求体上限 4MB；事件被截断到 4000 字符/条、500 条/批。
- 权限模型是「可信内网」级别：**不做沙箱**。worker 上跑的 agent 有该用户的全部权限——这是刻意的，Vibe Kanban 本身也是这个模型。

## 8. 已知取舍

| 取舍 | 原因 | 何时该改 |
|---|---|---|
| 单 coordinator | 避免引入共识协议 | 多租户 / 高可用时改用 Postgres + 行锁 |
| 长轮询而非 gRPC 流 | 零依赖、易调试 | worker 数量 > 500 时改 WebSocket |
| 产物留在 worker | 大 patch 不适合塞进日志 | 需要集中归档时接对象存储 |
| 无优先级 | 可预测性 | 有 SLA 分级需求时加 `priority` 字段 |
