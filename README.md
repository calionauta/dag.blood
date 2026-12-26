# dag.blood

A first-principles replication of [`danmestas/dagnats`](https://github.com/danmestas/dagnats) built in **Blood** (`anomalyco/blood` v0.0.22).

Instead of embedding a NATS server with 9 JetStream streams and 9 KV buckets, **dagblood** maps every durable workflow primitive onto a **single ACID pure-Blood SQLite database (`sql` + `sql.sqlite` / `bsqlite`)** plus Blood's built-in pure-Blood packages (`http`, `schedule`, `graph`, `metrics`, `ratelimit`).

## First-Principles Architecture (NATS/JetStream → SQLite)

| `dagnats` (NATS / JetStream) | `dagblood` (pure-Blood SQLite) |
| --- | --- |
| Stream `WORKFLOW_HISTORY` | Table `events` (`seq AUTOINCREMENT`, indexed by `(run_id, seq)`) |
| Stream `TASK_QUEUES` / `STICKY_TASKS` | Table `task_queue` (priority, `visible_at_ms`, `lease_expires_ms`, `sticky_worker_id`) |
| Stream `SLEEP_TIMERS` | Table `timers` (`sleep`, `retry`, `loop_delay`, `step_timeout`, `wait_timeout`, `approval_timeout`, `run_timeout`, `scheduled_run`, `advance`) |
| Stream `DEAD_LETTERS` | Table `dlq` (replay, soft-discard with undo, hard-discard) |
| Stream `EVENTS` | Table `subject_events` + `dagblood.subject.matches` (`*` and `>`) |
| Stream `TRIGGER_HISTORY` | Table `trigger_history` |
| Stream `BUILD_LOGS` | Table `task_logs` |
| KV `workflow_defs` | Tables `workflow_defs` + immutable `workflow_def_revisions` (pinned per run via BLAKE3 `def_hash`) |
| KV `workflow_runs` + checkpoints | Tables `runs` + `step_states` (with `checkpoint_data`, `dispatch_nonce`, `approval_token`) |
| KV `triggers` / `trigger_state` | Table `triggers` (`next_fire_ms`, `last_fired_ms`, atomic CAS claim) |
| KV `signals` / agent inputs | Tables `signals` + `agent_inputs` |
| KV `concurrency_runs` / leases | Table `leases` + SQLite count queries + `rate_limit_hits` |
| KV `http_idempotency` | Tables `http_responses` + `http_idempotency` |
| KV `console_audit` | Table `audit_log` |
| `nats-micro` control plane | REST + `/v1/controlplane/*` (deny-by-default capability gating) |

## Features Implemented

- **All 10 step types**: `normal`, `agent`, `agent_loop` (with durable checkpointing, `max_iterations`, `max_duration`, `loop_delay`, and `ContinueWait` input/time parking), `sub_workflow`, `map` (fan-out/fan-in), `sleep` (`duration`, `until_input_path`, `cron` + timezone), `wait_for_event`, `approval` (256-bit single-use CAS token), `planner` (runtime step materialization), and `respond` (synchronous durable HTTP endpoints).
- **All 15 DAG validation rules**: enforced via `dagblood.dag.validate`, including acyclicity via `graph.DiGraph.toposort()`, task/worker-group charsets, `skip_if`, retry bounds, `on_failure`/`compensate` rules, and typed step configs.
- **Durability & Semantics**: ADR-025 `dispatch_nonce` fencing with Protocol v2 claim-epoch rotation, `fixed`/`linear`/`exponential` retry backoff, `skip_if` dotpath conditions, `output_schema` JSON Schema validation, `on_failure` handlers, Saga `compensate` in reverse topological order, `cancel_on` signals, `concurrency.max_runs`/`max_steps`, `max_task_concurrency`, `singleton` leases, global & keyed rate limits, and deny-by-default `ControlPlane` capability grants.
- **All 5 trigger kinds**: `cron` (via `pkg/schedule` + timezone offsets), `webhook` (`POST /hooks/{path}`), `subject` (NATS `*`/`>` wildcards at `POST /events/{subject}`), `http` (synchronous `/api/{path}` with `Idempotency-Key`), and `run_terminal` (with `MAX_TRIGGER_DEPTH = 10` cycle guard).
- **Operator Web Console (`/console/`)**: Realtime **Datastar v1.0.5** hypermedia dashboard (bundle embedded directly in the native binary, zero CDN, CSP-safe `data-nonce` mode without `'unsafe-eval'`) powered by [`calionauta/datastar.blood`](https://github.com/calionauta/datastar.blood) (`v0.2.0`, zero-dependency ADR-conformant Datastar v1 SDK with thin HTTP adapter in `src/datastar.blood`). Includes zero-reload partial navigation (`popstate`-aware), synchronous `<title>` SSE patching, KPI sparklines, cubic-Bézier Throughput Spline/Area chart with interactive crosshair/tooltip, Run Status Donut, Latency & Step-Type bars, interactive topological SVG DAG Explorer (with `on_failure`/`compensate` bottom routing and node inspector), 4-tab Trigger & Schedule Studio, 250ms countdown bars, 1-click Approval/Reject and Task Queue Complete/Fail controls (inline Output JSON), plus Workflows, Triggers, Workers, Runs, Dead Letters, Logs, Metrics, Audit, Concurrency/Leases, Storage, and Config — with `loopback`, `basic`, `forward`, disabled-503, and read-only modes.
- **Observability**: Prometheus metrics (`/metrics` via `pkg/metrics`), OpenAPI 3.1 (`/openapi.json` + `/docs`), SSE stream (`/events/stream`), `/health*`, `/ready`.
- **Worker SDK**: `dagblood.worker.TaskHandler` service, `poll_once`, `drain_all`, plus HTTP bridge (`/v1/tasks/poll`, `/v1/tasks/{id}/resolve`, `/v1/tasks/{id}/heartbeat`, `/v1/tasks/{id}/logs`, `/v1/workers/register`, `/v1/tokens`).
- **Typed Cyclic StateGraph (`pkg/stategraph`)**: standalone, embeddable Blood package (`deps: [bsqlite]`, zero HTTP/console/DAG dependencies) with a `shareable service Store` + `SqliteStore` (WAL mode, works inside `hyper-blood` multi-worker apps). Supports explicit cycles with `max_steps` guard, compile-time reachability/dead-end validation, deterministic `step_key` idempotency, native **human-in-the-loop `.Pause` / `resume`** with 256-bit single-use transactional CAS `pause_token`, crash recovery (`continue_run`), **time-travel** (`history`, `snapshot_at`), and **non-destructive state fork** (`fork_from` with `parent_run_id` / `parent_revision` lineage).

### Embed only `stategraph` in another Blood service

```blood
Dep {
    name: "stategraph"
    source: .Git { url: "https://github.com/calionauta/dag.blood.git", tag: "v0.2.0", path: "pkg/stategraph" }
    caps: [.Clock, .Fs, .Random, .Stdio]
}
```

## Quickstart

```sh
# Check, test, and build native binary
blood check
blood test
bandage --fail-on warn
blood build dagblood.main -o ./dagblood

# Run the zero-config in-memory showcase (all step types + Saga + triggers)
./dagblood demo

# Start the single-process server (API + SQLite + timer/cron tick + Operator Console)
./dagblood serve --addr 127.0.0.1:8080 --db ./dagblood.db
```

Open `http://127.0.0.1:8080/console/` for the Operator Console, or use the CLI:

```sh
./dagblood status
./dagblood workflow register examples/code-review.json
./dagblood workflow list
./dagblood run start code-review-pipeline '{"pr":42}'
./dagblood run list
./dagblood trigger create code-review-pipeline --cron="*/5 * * * *"
./dagblood trigger test "0 * * * *" --tz=America/Sao_Paulo --count=3
./dagblood dlq list
./dagblood dlq replay 1
```

## Environment Variables

- `DAGBLOOD_HTTP_ADDR` — bind address (default `127.0.0.1:8080`)
- `DAGBLOOD_DB` — SQLite file path (default `./dagblood.db`; `serve` pre-creates/tightens it and its WAL/SHM sidecars to mode `0600`)
- `DAGBLOOD_ENV` — deployment environment seeded into `app_settings` (default `development`)
- `DAGBLOOD_SERVER` — remote server URL for CLI commands (default `http://127.0.0.1:8080`)
- `DAGBLOOD_CONSOLE_PASSWORD` — enables HTTP Basic Auth on non-loopback binds
- `DAGBLOOD_CONSOLE_TRUST_FORWARDED_AUTH=true` — trusts `X-Forwarded-User` on non-loopback binds
- `DAGBLOOD_CONSOLE_READONLY=true` — disables console POST mutations

## Worker Protocol v2 and Claim Fence

Workers may send `protocol_version` on `POST /v1/workers/register` and `POST /v1/tasks/poll`: absent or empty means `v1`, `v2` is explicit, and unknown/malformed values return a typed `400`. The negotiated version is stored on `workers.protocol_version`. Endpoints that are v2-only reject absent/`v1` versions with a typed `4xx`.

Every task claim and expired-lease reclaim increments the persisted `claim_epoch` and rotates `dispatch_nonce` on both `task_queue` and `step_states`, so a worker from before a reclaim is stale. The current `claim_epoch` and `dispatch_nonce` are included in the task payload (`TaskContext` and poll responses).

All `POST /v1/tasks/{id}/*` writes must carry `claim_epoch` and `dispatch_nonce` (heartbeat also carries `queue_id` + `worker_id` ownership; logs include `line`). Missing, empty, malformed, or stale fence values return `409` with zero side effects (no step transition, log row, event, usage, or effect); unfenced `v1` logs are rejected with `409`. Existing `v1` workers keep working as long as every write carries the fence.

`store_schema.migrate()` is idempotent and guarded (`PRAGMA table_info` / table checks), adding new T1 columns/tables to existing databases without dropping rows while propagating unrelated SQL errors. `/console/workers` shows each worker's protocol version and claim/fence state without nonce or token values; console telemetry JSON/SSE strips `dispatch_nonce` and `approval_token`.
