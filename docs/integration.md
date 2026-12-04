# 集成契约：接回 Vibe Kanban 后端

本仓库不改上游代码。下面是把它接进 Vibe Kanban 的具体位置与契约，按改动量从小到大排列。

## 1. 上游的假设

| crate | 现状 | 与联邦化的冲突 |
|---|---|---|
| `crates/workspace-manager` | 在本机创建并持有 workspace | workspace 被绑定在 server 所在机器 |
| `crates/worktree-manager` | 本地调用 `git worktree` | 无法在远程机器上建 |
| `crates/executors` | 按 `profile` 决定 agent argv，本地 spawn | argv 与子进程都要求本地 |
| `crates/db` | sqlx + SQLite，存 attempt 与日志 | 缺「执行主机」维度 |
| `crates/server` | 暴露 attempt / logs API | 需要新增 worker 与联邦任务的路由 |

## 2. 数据模型改动

只需一张关联表，不给现有表加宽：

```sql
CREATE TABLE federated_jobs (
  attempt_id      TEXT PRIMARY KEY REFERENCES task_attempts(id) ON DELETE CASCADE,
  coordinator_job TEXT NOT NULL,
  worker_id       TEXT,
  lease_id        TEXT,
  state           TEXT NOT NULL,   -- queued|leased|succeeded|failed|canceled|dead
  attempts        INTEGER NOT NULL DEFAULT 0,
  last_event_seq  INTEGER NOT NULL DEFAULT 0,
  updated_at      TEXT NOT NULL
);
CREATE INDEX federated_jobs_state ON federated_jobs(state);
```

`task_attempts` 不动。`executor_host` 这类信息从关联表 join 出来即可，避免污染主表。

## 3. 抽出 runner trait

`crates/workspace-manager` 里把「启动一次尝试」收敛成一个 trait，现有逻辑成为本地实现：

```rust
#[async_trait::async_trait]
pub trait AttemptRunner: Send + Sync {
    /// 启动一次 attempt，返回用于取消与订阅的句柄
    async fn start(&self, attempt: &TaskAttempt, prompt: &str) -> anyhow::Result<RunHandle>;
    /// 取消：本地实现发 SIGTERM，联邦实现调用 coordinator /cancel
    async fn cancel(&self, handle: &RunHandle) -> anyhow::Result<()>;
}

pub struct RunHandle {
    pub attempt_id: String,
    pub remote: Option<RemoteRef>, // 联邦模式下非空
}

pub struct RemoteRef {
    pub coordinator_job: String,
    pub worker_id: Option<String>,
}
```

`LocalRunner` 直接搬现有代码；`FederatedRunner` 只做四件事：

```
POST /v1/jobs                       -> coordinator_job
GET  /v1/jobs/{id}/stream?after=n   -> 逐行写入 execution_logs
POST /v1/jobs/{id}/cancel           -> 取消
GET  /v1/jobs/{id}                  -> 回填 final state 与 diffstat
```

## 4. 选择哪个 runner

环境变量优先，其次是 per-workspace 设置：

```rust
let runner: Arc<dyn AttemptRunner> = match std::env::var("FEDERATED_COORDINATOR_URL") {
    Ok(url) if !url.is_empty() => Arc::new(FederatedRunner::new(url, token)?),
    _ => Arc::new(LocalRunner::default()),
};
```

这条设计保证：**不配环境变量时行为与上游完全一致**，可以灰度上线、随时回滚。

## 5. 新增路由

| 路由 | 作用 |
|---|---|
| `GET /api/federated/workers` | 透传 `GET /v1/workers`，给 UI 显示有哪些执行节点 |
| `POST /api/federated/attempts/{id}/cancel` | 转发取消 |
| `GET /api/federated/attempts/{id}/stream` | SSE 透传（或由后端消费后走现有轮询） |

前端只需要在 attempt 卡片上加一个「执行节点」标签，其余 UI 不必改——日志、diff、PR 流程都能复用。

## 6. agent profile 的映射

上游 `profile.rs` 里的 agent 定义与 worker 配置是同一件事的两种表述：

```
上游 profile "claude-code"  ≡  worker agents["claude"] = ["claude","-p","--permission-mode","acceptEdits"]
```

约定：worker 的 `agents` 键名就是任务的 `agent` 字段值。不要试图让 coordinator 理解具体 CLI 参数——参数是 worker 的本地知识，随机器而变（Windows 与 macOS 的路径、可执行名都不同）。

## 7. 尚未实现的部分

诚实列出，避免误判可用度：

1. **产物下载**：worker 只回传路径，UI 拿不到 patch 内容。需要加 `GET /v1/jobs/{id}/artifacts/{name}`（带范围请求）。
2. **repo 缓存回收**：`workRoot/.repos` 会随仓库数量增长，目前无 TTL。
3. **worker 配额**：只有并发槽位，没有 token/成本预算。
4. **多 coordinator**：单实例，无选主。
5. **审批流**：上游的 approvals 机制未穿透到 worker，长任务遇到权限确认会卡住——这是接回上游前必须解决的第一个问题。

第 5 点尤其重要：本地执行时人可以点确认，远程执行时没有人守着终端。可行方案是把 approval 请求作为事件上行，由 coordinator 转给 UI，等回复再继续；在实现之前，远程任务只应使用免确认的 agent 参数（如 `--permission-mode acceptEdits`），并在文档中明示风险。
