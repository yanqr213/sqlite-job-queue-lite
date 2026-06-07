# SQLite Job Queue Lite

SQLite Job Queue Lite 是一个零运行时依赖的本地 SQLite 任务队列后端和 CLI。它适合独立开发者、小型 SaaS、自动化脚本、桌面工具、内部运维任务，以及任何“不值得上 Redis/RabbitMQ，但也不想把任务状态塞进临时文件”的场景。

它把任务存进一个普通 SQLite 数据库，支持 JSON payload、延迟执行、领取租约、visibility timeout、失败重试、死信、统计指标、CLI 操作和 worker 示例。核心实现只使用 Python 标准库。

## 特性

- 零第三方运行时依赖，只依赖 Python 标准库和 SQLite。
- 原子领取任务，使用 `BEGIN IMMEDIATE` 避免多个 worker 抢到同一个任务。
- 支持 `enqueue`、`lease`、`ack`、`fail`、`retry`、`dead-letter`、`reap` 和 `stats`。
- 支持延迟任务和 visibility timeout。worker 崩溃后，过期租约会被重新放回队列。
- JSON payload 原样存储，适合脚本和小型服务之间传递结构化参数。
- CLI 输出 JSON，方便 shell、CI、cron、systemd、Windows Task Scheduler 消费。
- 包含 worker 示例、单元测试和 GitHub Actions CI 配置。

## 适用场景

- 本地或单机 SaaS 后台任务，例如发邮件、生成报表、同步外部 API。
- 小规模自动化脚本，需要任务可重试、可审计、可恢复。
- 桌面应用或边缘设备，用 SQLite 保存待处理任务。
- 测试环境、开发工具、数据迁移脚本，不想引入额外服务。

如果你需要跨机高吞吐、复杂路由、优先级调度、严格实时调度或超大规模队列，请使用专业消息队列。这个项目的定位是轻量、透明、可嵌入。

## 安装

开发安装：

```bash
python -m pip install -e .
```

或直接通过源码运行：

```bash
PYTHONPATH=src python -m sqlite_job_queue_lite.cli --db queue.db init
```

Windows PowerShell：

```powershell
$env:PYTHONPATH = "src"
python -m sqlite_job_queue_lite.cli --db queue.db init
```

## Python 用法

```python
from sqlite_job_queue_lite import Queue

queue = Queue("queue.db")

job_id = queue.enqueue(
    {"email": "hello@example.com", "template": "welcome"},
    delay=5,
    max_attempts=3,
)

job = queue.lease(visibility_timeout=30)
if job is not None:
    try:
        print("processing", job.payload)
        queue.ack(job.id, job.lease_token or "")
    except Exception as exc:
        queue.fail(job.id, job.lease_token or "", error=str(exc), delay=10)
```

## CLI 快速开始

初始化数据库：

```bash
sqlite-job-queue --db queue.db init
```

入队：

```bash
sqlite-job-queue --db queue.db enqueue '{"email":"hello@example.com"}'
```

领取一个任务：

```bash
sqlite-job-queue --db queue.db lease --visibility-timeout 30
```

确认成功：

```bash
sqlite-job-queue --db queue.db ack 1 <lease_token>
```

标记失败并延迟重试：

```bash
sqlite-job-queue --db queue.db fail 1 <lease_token> --error "temporary API failure" --delay 15
```

手动重试死信任务：

```bash
sqlite-job-queue --db queue.db retry 1 --reset-attempts
```

手动送入死信：

```bash
sqlite-job-queue --db queue.db dead-letter 1 --error "invalid payload"
```

释放过期租约：

```bash
sqlite-job-queue --db queue.db reap
```

查看统计：

```bash
sqlite-job-queue --db queue.db stats
```

运行内置简单 worker，一次处理一个任务：

```bash
sqlite-job-queue --db queue.db worker --once
```

## 任务状态

| 状态 | 含义 |
| --- | --- |
| `queued` | 等待执行。`available_at` 到期后可被领取。 |
| `leased` | 已被 worker 领取。必须使用对应 `lease_token` 才能 ack 或 fail。 |
| `succeeded` | 已成功确认。 |
| `dead` | 达到最大尝试次数或被手动送入死信。 |

## 重试与死信

`lease()` 会把 `attempts` 加 1。`fail()` 根据当前 `attempts` 和 `max_attempts` 决定下一步：

- `attempts < max_attempts`：任务回到 `queued`，并可通过 `delay` 延迟下一次执行。
- `attempts >= max_attempts`：任务进入 `dead`。

死信任务不会自动执行。你可以检查 `last_error`，修复数据后使用 `retry()` 或 CLI 的 `retry` 命令重新入队。

## Visibility timeout

worker 领取任务后，如果进程崩溃或断电，任务可能停在 `leased` 状态。下一次 `lease()` 或显式 `reap()` 会释放 `leased_until` 已过期的租约，把任务重新放回 `queued`。

建议把 `visibility_timeout` 设置为“正常任务最大处理时间”的数倍。如果任务可能长时间运行，请拆分任务，或在你的应用层实现续租。

## Worker 示例

仓库包含两个示例：

- `examples/enqueue.py`：入队一个欢迎邮件任务。
- `examples/worker.py`：循环领取任务，成功时 ack，失败时指数退避重试。

运行：

```bash
python examples/enqueue.py
python examples/worker.py --db queue.db
```

## 指标

`stats()` 和 CLI `stats` 返回以下字段：

- `total`：总任务数。
- `ready`：当前可领取任务数。
- `queued`、`leased`、`succeeded`、`dead`：各状态数量。

示例：

```json
{
  "ok": true,
  "stats": {
    "queue": null,
    "total": 3,
    "ready": 1,
    "queued": 1,
    "leased": 1,
    "succeeded": 1,
    "dead": 0
  }
}
```

## 测试

```bash
python -m unittest discover -s tests
```

测试覆盖：

- 数据库 schema 和索引。
- 并发领取语义，确保同一任务不会被多个 worker 同时领取。
- 延迟任务、visibility timeout、失败重试、死信和手动 retry。
- CLI 的入队、领取、确认、失败、retry、死信和 worker once。
- worker 风格的成功和重试流程。

## 设计取舍

- SQLite 是单文件数据库，很适合本地、小规模和嵌入式场景，但不是跨机队列服务。
- 项目默认不删除 `succeeded` 或 `dead` 任务，方便审计。你可以按业务需要定期清理。
- CLI 默认输出 JSON，牺牲一点人类排版，换取脚本稳定性。
- 当前版本不内置优先级、任务唯一键或续租 API，保持核心简单。

## 许可证

MIT License，见 `LICENSE`。

---

# English

SQLite Job Queue Lite is a dependency-free local SQLite job queue backend and CLI for solo developers, small SaaS products, automation scripts, desktop tools, and internal operations.

It stores jobs in a regular SQLite database and supports JSON payloads, delayed execution, atomic leasing, visibility timeouts, retries, dead-letter jobs, metrics, a JSON-speaking CLI, and worker examples. The runtime package uses only the Python standard library.

## Features

- Zero third-party runtime dependencies.
- Atomic job leasing with `BEGIN IMMEDIATE`.
- `enqueue`, `lease`, `ack`, `fail`, `retry`, `dead-letter`, `reap`, and `stats`.
- Delay and visibility timeout support.
- JSON payloads for script-friendly structured data.
- CLI JSON output for shell scripts, CI, cron, systemd, and task schedulers.
- Worker examples, tests, and CI workflow included.

## Install

```bash
python -m pip install -e .
```

Run from source:

```bash
PYTHONPATH=src python -m sqlite_job_queue_lite.cli --db queue.db init
```

## Python Example

```python
from sqlite_job_queue_lite import Queue

queue = Queue("queue.db")
queue.enqueue({"email": "hello@example.com"}, delay=5, max_attempts=3)

job = queue.lease(visibility_timeout=30)
if job:
    try:
        print(job.payload)
        queue.ack(job.id, job.lease_token or "")
    except Exception as exc:
        queue.fail(job.id, job.lease_token or "", error=str(exc), delay=10)
```

## CLI Example

```bash
sqlite-job-queue --db queue.db init
sqlite-job-queue --db queue.db enqueue '{"email":"hello@example.com"}'
sqlite-job-queue --db queue.db lease --visibility-timeout 30
sqlite-job-queue --db queue.db ack 1 <lease_token>
sqlite-job-queue --db queue.db stats
```

## Job States

| State | Meaning |
| --- | --- |
| `queued` | Waiting to run. Ready when `available_at` has passed. |
| `leased` | Claimed by a worker and protected by a lease token. |
| `succeeded` | Successfully acknowledged. |
| `dead` | Max attempts reached or manually dead-lettered. |

## Testing

```bash
python -m unittest discover -s tests
```

The test suite covers schema creation, concurrent leasing, retry behavior, CLI flows, and worker-style processing.

## License

MIT License. See `LICENSE`.
