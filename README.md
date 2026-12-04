# vk-federated

<img src="assets/readme-banner.svg" alt="vk-federated: coordinator + registrable worker layer" width="100%">

> Coordinator + registrable worker layer for [Vibe Kanban](https://github.com/BloopAI/vibe-kanban).
> 把「执行」从服务端拆出来：worker 注册上来，就能在任意机器上跑 coding agent。

Vibe Kanban 的 workspace 绑定在服务端那台机器上——想在 GPU 机器、Mac、或另一台 Windows 上跑 agent，只能靠远程桌面。本项目把这件事拆成两个可独立部署的服务：

- **coordinator** — 任务队列、worker 注册表、租约调度、事件流、指标。无状态依赖，只写一个追加日志。
- **worker** — 注册 → 心跳 → 长轮询领活 → 建 git worktree → 跑 agent CLI → 流式回传 → 交产物。

两条服务加上一份协议就是全部。零第三方依赖，只需 Node 22+。

## 核心保证

| 保证 | 实现方式 |
|---|---|
| **不重复执行** | 租约 + fencing token：每次派发递增 `leaseSeq`，旧 worker 的完成上报一律 409 `LEASE_STALE` |
| **不丢任务** | 租约到期自动重排，`attempts` 超限进入 `dead`（死信），不会无限重试 |
| **可恢复** | 所有状态写入 append-only journal（带 fsync），重启重放即恢复；租约内任务自动重排 |
| **能力路由** | worker 声明 `agents / platform / labels / slots`，任务声明 `requires`，不匹配不会被派发 |
| **背压** | worker 上报并发槽位，coordinator 不会超发 |
| **可观测** | 每任务事件流（SSE / 游标轮询）+ Prometheus 文本指标 |

## 架构

```
                    ┌──────────────────────────────┐
   POST /v1/jobs ──▶│  coordinator                 │
   (kanban issue)   │  ├─ registry   (workers)     │
                    │  ├─ scheduler  (lease/fence) │
                    │  ├─ event log  (per job)     │
                    │  └─ journal    (append-only) │
                    └───────┬──────────────┬───────┘
                            │ lease        │ lease
                  ┌─────────▼────┐   ┌─────▼────────┐
                  │ worker (win) │   │ worker (mac) │
                  │ worktree #1  │   │ worktree #4  │
                  │  claude -p   │   │  codex exec  │
                  └──────────────┘   └──────────────┘
```

详细设计见 [docs/architecture.md](docs/architecture.md)，协议见 [docs/protocol.md](docs/protocol.md)。

## 快速开始

```bash
# 1. 启动协调服务（端口 8787）
node apps/coordinator/src/cli.mjs --port 8787 --join-token dev-token

# 2. 在任意机器上注册 worker
node apps/worker/src/cli.mjs \
  --coordinator http://127.0.0.1:8787 \
  --join-token dev-token \
  --agents '{"claude":["claude","-p"],"codex":["codex","exec","-"]}'

# 3. 派一个任务
curl -s -X POST http://127.0.0.1:8787/v1/jobs \
  -H "authorization: Bearer dev-token" \
  -H "content-type: application/json" \
  -d '{"repo":{"path":"D:/code/my-app"},"agent":"claude",
       "prompt":"把这个模块的测试补到 80% 覆盖","timeoutMs":1800000}'
```

也可以用 `examples/dispatch.mjs` 派活并实时打印日志：

```bash
node examples/dispatch.mjs --coordinator http://127.0.0.1:8787 --token dev-token \
  --repo D:/code/my-app --agent claude --prompt "修复 lint 错误"
```

## 与上游的关系

本仓库**不 fork、不修改** Vibe Kanban 的 Rust 后端，而是作为 sidecar 与它并存：

- 现有 `crates/executors` + `crates/worktree-manager` 保持不动，单机行为完全不变；
- 需要跨机器时，由 coordinator 接管派发，把「哪台机器执行」变成一个路由属性；
- 接回后端的表结构与接口契约写在 [docs/integration.md](docs/integration.md)，迁移分三步，见 [docs/migration.md](docs/migration.md)。

这样做的原因：上游 2026-04 转为社区维护，直接大改 Rust 后端会立刻产生维护负担；sidecar 可以先跑起来，等协议稳定再上游。

## 为什么是 pull 而不是 push

worker 主动长轮询领活，coordinator 不主动连 worker：

1. worker 通常在 NAT / 防火墙后，不需要入站端口；
2. coordinator 不会被慢 worker 阻塞（无连接池耗尽）；
3. worker 掉线只表现为「不再领取」，租约到期自然回收，不需要额外的探测协议。

代价是空转轮询。实测 cost 很低（单次 204 响应 < 1KB），25s 长轮询下每个 worker 约 2.4 次/分钟。

## 目录

```
apps/coordinator/src  store.mjs(日志) core.mjs(引擎) server.mjs(HTTP) cli.mjs
apps/worker/src       client.mjs(重试) executor.mjs(worktree+进程) runner.mjs(主循环)
packages/protocol     schema 校验、错误码、哈希
tests                 6 个协调层测试 + 2 个端到端测试
assets                展示图成品(SVG)与 HTML 源文件
```

## 限制

- 单 coordinator 实例（无 Raft）；journal 重放可恢复但无多副本。
- 事件流是内存 + 日志双写，单任务上限 5000 条（超出滚动丢弃最旧）。
- Windows 上进程树用 `taskkill /T /F`，POSIX 用进程组信号；两者都不保证捕获脱离进程组的孙进程。
- 任务产物（patch、diffstat）留在 worker 本地，coordinator 只存元数据与路径。

## 测试

```bash
node --test tests/coordinator.test.mjs   # 租约、fencing、幂等、能力路由、死信
node --test tests/e2e.test.mjs           # 真实 worktree + 假 agent + 超时杀进程
```

## License

Apache-2.0，与上游一致。本项目为独立实现，未复制上游源码。
