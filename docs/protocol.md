# 协议规范 v1

Base URL: `http://<coordinator>:<port>`，全部走 JSON over HTTP/1.1。
认证：`Authorization: Bearer <token>`。`joinToken` 为主令牌，worker 注册后获得独立 token。

## 1. 端点

| Method | Path | 作用域 | 说明 |
|---|---|---|---|
| POST | `/v1/workers/register` | admin | 注册 worker，返回 `workerId` 与 `token` |
| POST | `/v1/workers/heartbeat` | worker | 心跳，维持 online 状态 |
| POST | `/v1/workers/lease` | worker | 长轮询领取任务；无任务返回 204 |
| GET | `/v1/workers` | admin/worker | 列出 worker 与在线状态 |
| POST | `/v1/jobs` | admin | 建任务（支持 `idemKey`） |
| GET | `/v1/jobs?state=&limit=` | admin/worker | 列表 |
| GET | `/v1/jobs/{id}` | admin/worker | 详情 |
| POST | `/v1/jobs/{id}/renew` | worker | 续租 |
| POST | `/v1/jobs/{id}/events` | worker | 批量上报日志 |
| POST | `/v1/jobs/{id}/complete` | worker | 结束任务 |
| POST | `/v1/jobs/{id}/cancel` | admin | 取消 |
| GET | `/v1/jobs/{id}/events?after=` | admin/worker | 游标拉取事件 |
| GET | `/v1/jobs/{id}/stream` | admin/worker | SSE 实时事件 |
| GET | `/healthz` | 无 | 存活探针 |
| GET | `/metrics` | admin | Prometheus 文本 |
| GET | `/v1/version` | 无 | 协议版本 |

## 2. 注册

```http
POST /v1/workers/register
{"name":"win-gpu-01","platform":"win32","agents":["claude","codex"],
 "slots":2,"labels":{"zone":"cn-east","gpu":"4090"}}
```

```json
201 {"workerId":"w_a1b2...","token":"wk_...","protocolVersion":1,
     "leaseTtlMs":60000,"heartbeatIntervalMs":30000}
```

`token` 只在注册时返回一次。worker 必须落在本地 `worker.json`（权限 0600），后续重启用它恢复身份。

## 3. 建任务

```json
POST /v1/jobs
{
  "repo": {"path": "D:/code/app", "ref": "main"},
  "agent": "claude",
  "prompt": "补齐支付模块的单测",
  "timeoutMs": 1800000,
  "maxAttempts": 3,
  "requires": {"platform": "win32", "labels": {"zone": "cn-east"}},
  "metadata": {"issue": "VK-421"},
  "idemKey": "VK-421-attempt-1"
}
```

`repo` 二选一：`path`（worker 本地路径）或 `url`（worker 会 `clone --bare` 到缓存后建 worktree）。
同 `idemKey` 重复提交返回 `200` 且 `deduplicated: true`。

## 4. 领取

```json
POST /v1/workers/lease
{"waitMs": 25000}
```

```json
200 {"job": {...}, "lease": {"id":"job_x#2","ttlMs":60000,"expiresAt":1770000000000}}
204 （无任务，长轮询超时）
```

`waitMs` 上限 60000。返回 204 不代表出错，worker 应立即再次轮询。

## 5. 续租与上报

```json
POST /v1/jobs/{id}/renew
{"leaseId":"job_x#2","ttlMs":60000}
→ 200 {"expiresAt":1770000060000,"ttlMs":60000}

POST /v1/jobs/{id}/events
{"leaseId":"job_x#2","events":[
  {"stream":"stdout","level":"info","message":"editing src/pay.ts"}]}
→ 200 {"accepted":1,"total":37}

POST /v1/jobs/{id}/complete
{"leaseId":"job_x#2","status":"success","exitCode":0,
 "summary":"agent exited successfully","diffstat":"2 files changed",
 "artifacts":[{"name":"changes.patch","path":"...","size":4821}]}
→ 200 {"job":{...},"idempotent":false}
```

`status` 取 `success | failure | canceled`。产物只在 worker 本地，coordinator 只存 `name/path/size`。

## 6. 事件流

```
GET /v1/jobs/{id}/stream?after=12
event: state
data: {"job":{...}}

event: log
data: {"seq":13,"at":"...","stream":"stdout","level":"info","message":"..."}

event: end
data: {"state":"succeeded"}
```

`seq` 单调递增，断线后带 `after` 重连即可续传。服务端每 700ms 发一次 `: ping`。

## 7. 错误码

| HTTP | code | 含义 | 调用方应对 |
|---|---|---|---|
| 400 | `INVALID_*` | 请求体不合法 | 修请求，不要重试 |
| 401 | `UNAUTHORIZED` | 令牌缺失/错误 | 停止，重新注册 |
| 403 | `FORBIDDEN` | 令牌作用域不符 | 修权限模型 |
| 404 | `JOB_NOT_FOUND` / `WORKER_NOT_FOUND` | 对象不存在 | 核对 ID |
| 409 | `LEASE_STALE` | 租约已被回收或替换 | **放弃该任务**，不要重试上报 |
| 409 | `JOB_ALREADY_TERMINAL` | 任务已终结且结果不同 | 记录并放弃 |
| 413 | `BODY_TOO_LARGE` | 请求体超过 4MB | 拆分事件批次 |
| 500 | `INTERNAL` | coordinator 内部错误 | 指数退避重试 |

## 8. 版本化

`protocolVersion` 在注册响应与 `/v1/version` 中返回。破坏性变更升主版本并改路径（`/v2/...`），旧路径保留一个大版本周期。
worker 端不匹配时应拒绝启动，而不是尝试降级——半兼容的分布式系统比不同步的更难排查。
