# dag.blood

A first-principles replication of [`danmestas/dagnats`](https://github.com/danmestas/dagnats) built in **Blood** (`anomalyco/blood` v0.0.24).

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

- **All 11 step types**: `normal`, `agent`, `agent_loop` (with durable checkpointing, `max_iterations`, `max_duration`, `loop_delay`, and `ContinueWait` input/time parking), `sub_workflow`, `map` (fan-out/fan-in), `sleep` (`duration`, `until_input_path`, `cron` + timezone), `wait_for_event`, `approval` (256-bit single-use CAS token), `planner` (runtime step materialization), `respond` (synchronous durable HTTP endpoints), and `state_graph` (checkpointed SQLite-only cyclic graph step).
- **All 15 DAG validation rules**: enforced via `dagblood.dag.validate`, including acyclicity via `graph.DiGraph.toposort()`, task/worker-group charsets, `skip_if`, retry bounds, `on_failure`/`compensate` rules, `state_graph` reachability, and typed step configs; plus a complete fluent `WorkflowBuilder` DSL and canonical sorted-key BLAKE3 `def_hash`.
- **Durability & Semantics**: SQLite WAL mode with `busy_timeout=5000`, `sql.Db.begin(.Immediate)` / savepoint-safe transactions, 10 hot-path indexes, generation-cached `RedactionIndex`, ADR-025 `dispatch_nonce` fencing with Protocol v2 claim-epoch rotation, `fixed`/`linear`/`exponential` retry backoff, `skip_if` dotpath conditions, `output_schema` JSON Schema validation, `on_failure` handlers, Saga `compensate` in reverse topological order, `cancel_on` signals, `concurrency.max_runs`/`max_steps`, `max_task_concurrency`, `singleton` leases, global & keyed rate limits, and deny-by-default `ControlPlane` capability grants.
- **All 6 trigger kinds**: `cron` (via `pkg/schedule` + timezone offsets), `webhook` (`POST /hooks/{path}`), `subject` (NATS `*`/`>` wildcards at `POST /events/{subject}`), `http` (synchronous `/api/{path}` with `Idempotency-Key`), `run_terminal` (with `MAX_TRIGGER_DEPTH = 10` cycle guard), and reactive `event` (wildcard matching on `budget.*`, `quota.exceeded`, `policy.deny`, `run.$status` with recursion guard).
- **Mission Control Operator Console (`/console/`)**: Realtime **Datastar v1.0.5** hypermedia dashboard (bundle embedded directly in the native binary, zero CDN, per-response `Content-Security-Policy` header with matching nonce and zero `'unsafe-eval'`) powered by [`calionauta/datastar.blood`](https://github.com/calionauta/datastar.blood). Includes 4-group 18-link compact sidebar (collapsible mobile drawer), `⌘K` Command Palette, zero-reload partial navigation (`popstate`-aware), synchronous `<title>` SSE patching, KPI sparklines (honest `—` / `NO TERMINAL` when zero terminal runs exist), cubic-Bézier Throughput Spline/Area chart, Run Status Donut, Latency & Step-Type bars, interactive topological SVG DAG Explorer, slide-over Trigger & Schedule Studio, Run Detail Debugger with 5 live-counted tabs (`Stream`, `Effects`, `Futures`, `Workspace`, `Governance`), live polling stream tail, inline `Send Signal` on pending signal futures, guided Authority Grant Builder + dry-run Policy Simulator, Secrets copy/rotate, Tools/Catalog row-level `Invoke`, Policies Middleware Chain Builder, Workers chips, Usage jumps, Dead Letters, Logs, Metrics, Audit, Concurrency/Leases, Storage, and Config — with `loopback`, `basic`, `forward`, disabled-503, and read-only modes.
- **Observability & API**: Prometheus metrics (`/metrics` via `pkg/metrics`), OpenAPI 3.1 (`/openapi.json` + `/docs`), SSE stream (`/events/stream`), `/health*`, `/ready`, unified `/v1/workflows` & `/v1/runs` aliases, and `ETag`/`If-None-Match` (`304 Not Modified`) on workspace, artifacts, and catalog endpoints.
- **Typed Worker SDK v2**: `dagblood.worker.TaskHandler` service, `TaskContext.{heartbeat,record_effect,append_stream,report_usage}`, `poll_once_checked`, `poll_once`, `drain_all`, default `protocol_version = "v2"`, plus HTTP bridge (`GET /v1/workers`, `/v1/tasks/poll`, `/v1/tasks/{id}/resolve`, `/v1/tasks/{id}/heartbeat`, `/v1/tasks/{id}/logs`, `/v1/workers/register`, `/v1/tokens`) with constant-time bearer token verification.
- **Typed Cyclic StateGraph (`pkg/stategraph`)**: standalone, embeddable Blood package (`deps: [bsqlite]`, zero HTTP/console/DAG dependencies) with a `shareable service Store` + `SqliteStore` (WAL mode, works inside `hyper-blood` multi-worker apps). Supports explicit cycles with `max_steps` guard, compile-time reachability/dead-end validation, deterministic `step_key` idempotency, native **human-in-the-loop `.Pause` / `resume`** with 256-bit single-use transactional CAS `pause_token`, crash recovery (`continue_run`), **time-travel** (`history`, `snapshot_at`), and **non-destructive state fork** (`fork_from` with `parent_run_id` / `parent_revision` lineage).

### Embed only `stategraph` in another Blood service

```blood
Dep {
    name: "stategraph"
    source: .Git { url: "https://github.com/calionauta/dag.blood.git", tag: "v0.3.0", path: "pkg/stategraph" }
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
./dagblood doctor
./dagblood run fork <run_id> <revision> --json
./dagblood authority list
./dagblood authority simulate <actor> <resource_type> <operation> <target>
./dagblood secret list
./dagblood policy list
./dagblood usage --json
./dagblood catalog --json
./dagblood workers
./dagblood storage stats
./dagblood storage prune --keep-events=500
```

CLI commands exit with real non-zero exit codes on errors, support `--json` for raw JSON output (compact tables by default), honor `DAGBLOOD_SERVER` env precedence, and validate `--addr` / `DAGBLOOD_HTTP_ADDR` fail-fast (port `1..=65535`).

## Environment Variables

- `DAGBLOOD_HTTP_ADDR` — bind address (default `127.0.0.1:8080`)
- `DAGBLOOD_DB` — SQLite file path (default `./dagblood.db`; `serve` pre-creates/tightens it and its WAL/SHM sidecars to mode `0600`)
- `DAGBLOOD_ENV` — deployment environment seeded into `app_settings` (unset/empty is stored as `""` so `?env` placeholders in authority grants fail closed)
- `DAGBLOOD_SERVER` — remote server URL for CLI commands (default `http://127.0.0.1:8080`)
- `DAGBLOOD_CONSOLE_PASSWORD` — enables HTTP Basic Auth on non-loopback binds
- `DAGBLOOD_CONSOLE_TRUST_FORWARDED_AUTH=true` — trusts `X-Forwarded-User` on non-loopback binds
- `DAGBLOOD_CONSOLE_READONLY=true` — disables console POST mutations
- `DAGBLOOD_DATA_DIR` — content-addressed blob and workspace root directory (default `<dirname(db_path)>/dagblood-data`, or `./dagblood-data` for bare filenames / `:memory:`)
- `DAGBLOOD_RETENTION_KEEP_EVENTS` — terminal-run retention event/log window `N` (default `500`)
- `DAGBLOOD_WORKSPACE_QUOTA_BYTES` — default per-run workspace quota in bytes (default `67108864` / 64 MiB)
- `DAGBLOOD_ARTIFACT_WAIT_MS` — bounded artifact wait timeout in milliseconds (default `5000`)
- `DAGBLOOD_ALLOW_SIMULATE_CRASH` — dev/test-only gate for `simulate-crash` (default `false`; returns `403` unless explicitly `true`)
- `DAGBLOOD_MIDDLEWARE` — env-level policy middleware JSON array (default `[]`, validated fail-fast before listen in `main.blood`)
- `DAGBLOOD_MCP_SERVERS` — env-only HTTP MCP server import JSON array (default `[]`, validated fail-fast before listen in `main.blood`; no workflow-level MCP server declaration)

**Configuration precedence**: `CLI flags` -> `DAGBLOOD_* env in root main.blood` -> `workflow declarations` -> `tool/step pins` -> `run overrides` (with effective quotas/capabilities taking the stricter intersection/minimum where applicable).

## Worker Protocol v2 and Claim Fence

Workers may send `protocol_version` on `POST /v1/workers/register` and `POST /v1/tasks/poll`: absent or empty means `v1`, `v2` is explicit, and unknown/malformed values return a typed `400`. The negotiated version is stored on `workers.protocol_version`. Endpoints that are v2-only reject absent/`v1` versions with a typed `4xx`.

Every task claim and expired-lease reclaim increments the persisted `claim_epoch` and rotates `dispatch_nonce` on both `task_queue` and `step_states`, so a worker from before a reclaim is stale. The current `claim_epoch` and `dispatch_nonce` are included in the task payload (`TaskContext` and poll responses).

All `POST /v1/tasks/{id}/*` writes must carry `claim_epoch` and `dispatch_nonce` (heartbeat also carries `queue_id` + `worker_id` ownership; logs include `line`). Missing, empty, malformed, or stale fence values return `409` with zero side effects (no step transition, log row, event, usage, or effect); unfenced `v1` logs are rejected with `409`. Existing `v1` workers keep working as long as every write carries the fence.

`store_schema.migrate()` is idempotent and guarded (`PRAGMA table_info` / table checks), adding new columns/tables and 10 hot-path indexes to existing databases without dropping rows while propagating unrelated SQL errors. Worker routes remain open when zero active `worker_tokens` exist and enforce constant-time `Authorization: Bearer <token>` checks (`401`) once active tokens exist. `GET /v1/workers` returns registered workers, and `/console/workers` shows each worker's protocol version, declared grants, and claim/fence state without nonce or token values; console telemetry JSON/SSE strips `dispatch_nonce` and `approval_token`. Unified API aliases `GET /v1/workflows`, `POST /v1/workflows`, `GET /v1/runs`, and `POST /v1/runs` mirror `/workflows` and `/runs`.

Typed Worker SDK v2 (`src/worker.blood`) defaults `WorkerConfig.protocol_version` to `"v2"`, adds `TaskContext.{heartbeat,record_effect,append_stream,report_usage}`, and exposes `poll_once_checked -> Result<bool, EngineError>` while keeping `poll_once` and `drain_all` backward-compatible.

## Authority Kernel

`dagblood.authority` provides a single capability authority kernel used by step dispatch, `/v1/controlplane/*`, approval resolution, and resource operations.

- **Grant grammar**: `resource-type(owner) @ recipient : operation : target`, supporting resource types `network`, `filesystem`, `tool`, `path`, and `secret` (with trailing `*` prefix wildcards). Malformed syntax, unknown resource types, or unknown placeholders fail fast with `4xx` and zero persisted rows on workflow registration, worker registration, and card creation.
- **Placeholders**: `?agent` (worker/agent identity), `?workflow` (workflow name), and `?env` (read from `DAGBLOOD_ENV` into `ConsoleConfig` and `app_settings`). Unset/empty `DAGBLOOD_ENV` or any unresolved placeholder always fails closed.
- **Narrowing & Cascade Revocation**: Derived cards (`parent_id`) may narrow only across all five grammar components (widening attempts are rejected with `422` and zero rows). Revoking a card (`POST /v1/authority/cards/{id}/revoke`) cascades to every derived descendant card and records entries in `authority_revocations` and `audit_log`.
- **Effective Capabilities**: For card resource operations (`network`, `filesystem`, `tool`, `path`, and non-reveal `secret` operations), effective capability is the intersection of declared workflow `grants`, step `grants`, worker `grants`, and active `authority_cards` (absent declarations default to unrestricted only for those non-reveal operations).
- **Distinct Deny-by-Default Paths**:
  - `secret.reveal` requires an explicit active `secret(...) @ ... : reveal : ...` card (`*` never matches or derives `reveal`; zero cards returns `403`).
  - Legacy capability aliases (`control-plane`) remain deny-by-default and are granted only when explicitly declared in the step's `required_capabilities` (no card required).
  - Approval resolution routes through the same kernel, allowing zero-card authenticated operator actors while recording `policy.allow` / `policy.deny` in `events`.
- **Unified Audit Trail**: Every authorization decision is recorded as a typed `policy.allow` or `policy.deny` row in the unified `events` table (no separate decision/audit table); `audit_log` remains human-operator-only.
- **API, CLI & Console**:
  - `GET /v1/authority/cards` — list cards and revocation status
  - `POST /v1/authority/cards` — issue a root or narrowed derived card
  - `POST /v1/authority/cards/{id}/revoke` — cascade-revoke a card and descendants
  - `GET /v1/authority/decisions` — list `policy.allow` / `policy.deny` events
  - `POST /v1/authority/simulate` — zero-side-effect dry-run policy simulator returning `allowed`, `reason`, `matched_card_id`, `blocking_layer`, and `suggested_grant`
  - `dagblood authority list|grant|revoke|simulate` — CLI counterparts
  - `/console/authority` — operator view with guided Grant Builder, dry-run Policy Simulator, card revocation, and cross-linked recent `policy.deny` decisions (honours `loopback`, `basic`, `forward`, `disabled-503`, and `readonly` modes).

## Opaque Secrets

`dagblood.secrets` stores immutable, revision-pinned secrets behind opaque handles so plaintext values stay out of workflows, checkpoints, logs, events, telemetry, and console views.

- **Handle format**: `secret://<name>@<revision>` (secret name charset `[a-zA-Z0-9._/-]` without leading/trailing `/`, `//`, or `..`; monotonic integer `revision >= 1`). Parsed and validated fail-fast via `parse_secret_ref`.
- **At-rest storage**: Secret values are stored at rest exclusively in the `0600` SQLite database file (`ensure_db_file_mode` tightens the DB and `-wal`/`-shm`/`-journal` sidecars). There is **no** application-layer encryption, no extra crypto dependency, and no `DAGBLOOD_SECRET_KEY` obfuscation.
- **Redaction everywhere**: Known secret values (raw, JSON-escaped, and HTML-escaped, sorted longest-first) are cached per generation via `RedactionIndex` (bumped automatically on create/rotate) and replaced with `[REDACTED]` at persistence boundaries (`events`, `task_logs`, `audit_log`, `step_states.checkpoint_data`, run input/output/error paths) and on all non-reveal HTTP, SSE, telemetry, and console HTML outputs.
- **Gated revision-pinned reveal**: The sole allowed plaintext egress is `POST /v1/secrets/{name}/reveal`, authorized strictly through `dagblood.authority` (`resource_type: "secret"`, `operation: "reveal"`, `target: name`). Zero cards or non-reveal grants return `403` with zero plaintext; missing or invalid `revision` returns `400`; missing secret/revision (when authorized) returns `404`. Authorized reveals emit a `secret.revealed` event into the unified `events` table carrying only handle and revision metadata (never plaintext) and return deterministic values by pinned revision.
- **API, CLI & Console**:
  - `GET /v1/secrets` — list secret metadata and latest handle (no plaintext)
  - `GET /v1/secrets/{name}` — secret metadata and immutable revisions list (no plaintext)
  - `POST /v1/secrets` — create a secret with immutable revision 1
  - `POST /v1/secrets/{name}/revisions` — append a new immutable revision
  - `POST /v1/secrets/{name}/reveal` — reveal a pinned revision (requires explicit `secret:reveal` authority card)
  - `dagblood secret list|create|rotate` — CLI counterparts
  - `/console/secrets` — operator view showing handles, immutable revisions, `Copy Handle`/`Copy cURL`/`Rotate (+rev)` controls, and recent `secret.revealed` audit events with zero plaintext (honours `loopback`, `basic`, `forward`, `disabled-503`, and `readonly` modes).

## Tool Registry

`dagblood.tools` provides a versioned, immutable tool registry (`tools` and `tools_revisions` tables, BLAKE3 `revision_hash`) and a single host-side `invoke_tool` entrypoint.

- **Immutable versions**: Every `(name, version)` stores full typed metadata (`transport_kind`, `commands`, `positional_args`, `options`, `constraints`, `streams`, `result_schema`, `error_cases`, and optional `middleware` array slot). Re-registering the same `(name, version)` with a different payload fails fast with `409 Conflict`; registering a new version leaves prior versions immutable.
- **Declared transports (zero host shell)**: Only `http`, `mcp` (JSON-RPC 2.0 `tools/call` POST), and `worker_group` (durable `task_queue` enqueue returning an immediate `202` receipt without holding a connection) are accepted. Shell/exec transports (`shell`, `exec`, `bash`, `sh`, `cmd`, `powershell`, `subprocess`, `command`, `cli`) are rejected fail-fast with `400 Bad Request`.
- **Pinned workflow steps**: `StepDef` supports an optional `tool: { "name": "...", "version": "..." }` pin (validated for shape in `dagblood.dag.validate`). Unknown `(name, version)` pins fail fast at workflow registration (`422`, zero persisted workflow rows) and at dispatch (`step` failed permanently). Unpinned legacy `task` and `worker_group` steps remain unchanged.
- **Single `invoke_tool` pipeline**: All invocations (REST, CLI, console, and host-executed workflow steps) pass through ordered stages:
  1. Authority gate (`tool:invoke`, denies with `403` strictly before secret resolution)
  2. Middleware seam (extension point for declarative middleware)
  3. Secret resolution (`secret://<name>@<revision>` handles resolved solely via `dagblood.secrets.reveal_secret`, never persisted in plaintext)
  4. Effect journal seam (record/replay extension point)
  5. Declared transport execution (`http` | `mcp` | `worker_group`)
  6. Metering seam
  7. Typed `tool.invoked` event appended to the unified `events` log (secret-redacted)
- **REST API, CLI & Console**:
  - `POST /v1/tools` — register an immutable tool version (`201` created, `200` identical hash, `409` conflict, `400` invalid/shell transport)
  - `GET /v1/tools` — list registered tools and immutable version lists
  - `GET /v1/tools/{name}` — tool summary and all immutable revisions
  - `GET /v1/tools/{name}/versions/{version}` — full immutable revision metadata
  - `POST /v1/tools/{name}/invoke` — invoke a pinned (or latest) version via `invoke_tool` (`200` HTTP/MCP or `202` `worker_group` receipt)
  - `dagblood tool invoke <name> [--version=<v>] [args-json]` — invokes the exact same `invoke_tool` pipeline with full host services (or remotely when `--server` is set)
  - `/console/tools` — operator view displaying registered tools, immutable versions, workflow step pins, recent `tool.invoked` events, and labelled register/invoke forms with a result status box (honours `loopback`, `basic`, `forward`, `disabled-503`, and `readonly` modes).

## Policy Middleware & Shared Metering (`src/policy.blood`, `src/metering.blood`)

- **Fixed host-enforced order**: Both task dispatch (`src/engine_advance.blood`) and every `invoke_tool` execution (`src/tools.blood`) evaluate declarative middleware strictly in order `env -> workflow -> tool`:
  1. `env` — loaded from `DAGBLOOD_MIDDLEWARE` (validated fail-fast at startup **before** listening and persisted into `app_settings("dagblood_middleware")`; unset/empty defaults to `"[]"`)
  2. `workflow` — optional `middleware` JSON array on `WorkflowDef` (validated fail-fast in `dagblood.dag.validate`, zero persisted workflow row on error)
  3. `tool` — `middleware` JSON array on `tools_revisions` (validated fail-fast in `register_tool` with `400`, zero persisted row on error)
- **Built-in middlewares** (`[{ "name": "...", "config": { ... }, "secret_scopes": ["..."] }]`):
  - `approval` — inserts a pending row in `policy_approvals` with a random 256-bit single-use CAS `approval_token` (never exposed in API JSON, console HTML, SSE, or events) and blocks execution with `409 approval_pending`.
  - `redaction` — scrubs known stored secret plaintext values via `dagblood.store.redact_text`.
  - `rate_limit` — enforces sliding-window limits by reusing the existing `rate_limit_hits` table (`429 rate_limited`).
  - `path_policy` — enforces root containment (`validate_path_containment`, shared with per-run workspaces), rejecting `..`, absolute escapes, null bytes, backslashes, and prefix/extension rule violations.
  - `budget` — checks cumulative usage against `max_tokens`, `max_cost`, `max_bytes`, and `max_calls` through the shared `usage_ledger` metering core (`src/metering.blood`, `429 budget_exceeded`).
- **Secret scopes**: Declared `secret_scopes` are validated for strict charset hygiene (no `..`) and enforced through `dagblood.authority.enforce` (`resource_type: "secret"`, default `operation: "read"` or `"reveal"` when configured).
- **Deterministic replay**: Decisions keyed by `(run_id, step_id, iteration, seq, stage, middleware)` are stored in `policy_replay_decisions` (when `run_id != ""`). Replaying the exact key consumes the recorded outcome (`allow`, `approved`, `rejected`, `deny`, `pending`) without re-consuming approval CAS tokens or inserting new `rate_limit_hits` rows.
- **REST API, CLI & Console**:
  - `GET /v1/policies` — active env middleware chain, workflow/tool policy declarations, and pending policy approvals (`approval_token` scrubbed)
  - `GET /v1/policies/decisions` — recent policy middleware decision events from the unified `events` log
  - `POST /v1/policies/approvals/{id}/resolve` — body `{"approved": true|false, "actor": "...", "reason": "..."}` (single-use server-side CAS; duplicate resolve returns `409`; updates replay decision, advances unblocked steps, and writes `audit_log` + typed events)
  - `dagblood policy list|decisions|approve` — CLI counterparts
  - `/console/policies` — operator view with interactive Middleware Chain Builder, env/workflow/tool declarations, pending approvals with labelled Approve/Reject controls (zero token exposure), and recent decisions (honours `loopback`, `basic`, `forward`, `disabled-503`, and `readonly` modes).

## Effect Journal (`src/effects.blood`)

`dagblood.effects` provides first-write-wins record-or-replay backed by the durable `step_effects` table (`PRIMARY KEY (run_id, step_id, iteration, seq, effect_key)`), with host-allocated `seq` per `(run_id, step_id, iteration)` and automatic secret redaction via `dagblood.store.redact_text`.

- **Three host-mediated surfaces**:
  1. **Worker effects**: `POST /v1/tasks/{id}/effects/{effect_key}` (Protocol `v2`-only; absent/`v1` returns `400`). Guarded by `store.verify_claim_fence` so stale, missing, empty, or malformed `claim_epoch`/`dispatch_nonce` values return `409` with zero side effects (no `step_effects` row, no event).
  2. **Host-side HTTP/MCP tool transport**: `dagblood.tools.invoke_tool` checks `step_effects` (`effect_key` default `http:<tool>@<version>` or `mcp:<tool>@<version>`) **before** secret resolution and **before** `http.Client`. Replay hits emit `effect.replayed` and return the cached redacted result without a second outbound call; misses execute host-side with per-iteration retries on transient failures and persist the outcome.
  3. **`agent_loop` model dispatch**: uses the same fenced `v2` endpoint with `effect_key = "model"`, tagged `surface = "model"`. Supports both worker-submitted model outcomes and optional host-side HTTP `dispatch: { url, method, headers, body }` execution on cache miss so re-calls after lease abandon and reclaim replay the recorded result without a second model call.
- **Transient vs. permanent classification (`classify_outcome`)**:
  - **Transient (`"transient"`)**: timeouts, network/transport errors, HTTP `5xx`, `408`, `429`, and lease abandon / worker loss. Retries are scoped strictly within the current `iteration` up to `max_retries` (default `3`, configurable per step); once `retry_count >= max_retries`, retries stop for that iteration. Advancing `agent_loop` to `iteration + 1` starts with a fresh per-iteration retry budget.
  - **Permanent (`"permanent"`)**: validation/auth errors, HTTP `4xx` except `408`/`429`, or explicit `permanent: true`. Stops immediately with zero retries (`retryable: false`).
- **Unified events**: emits `"effect.recorded"`, `"effect.replayed"`, and `"effect.failed"` into the unified `events` log (no separate audit table).
- **REST API & Console**:
  - `POST /v1/tasks/{id}/effects/{effect_key}` — v2-only fenced record-or-replay (`201` new record, `200` replay or error classification, `409` stale/wrong fence or mismatched iteration, `400` absent/`v1` protocol version)
  - `GET /runs/{id}/effects` — list all redacted `step_effects` rows for a run ordered by `(iteration, seq)` (`404` if run not found)
  - `/console/runs/{id}` includes an **Effects** panel displaying step, iteration, seq, effect key, surface, status, error kind, retry count, and claim epoch (no secrets); `/console/storage` includes `step_effects`.
- **Peer-idempotency caveat**: the journal prevents duplicate replays *after* an outcome is durably recorded in SQLite, but if a process crashes *after* a remote external API accepts a write and *before* the response is persisted locally, the host cannot know whether the remote side committed. External mutating endpoints must still accept peer idempotency keys.

## Durable Streams (`src/streams.blood`)

`dagblood.streams` provides durable, per-run resumable streams directly over the unified `events` table (`seq AUTOINCREMENT`) with **no separate stream log or audit table**.

- **Catch-up & One-Shot Frames (`GET /runs/{id}/stream`)**:
  - Cursor precedence: `?after_seq=<N>` query parameter, then `Last-Event-ID` header, else `0`. Malformed or negative cursors return `400`.
  - Queries strictly `WHERE run_id = $run_id AND seq > $after_seq ORDER BY seq ASC LIMIT $limit`, guaranteeing exactly-once delivery per `seq` across disconnects, reconnects, and reloads without mixing parent run events into child `seq`s.
  - Supports JSON (`200 application/json`, default) and one-shot SSE framing (`200 text/event-stream` via `Accept: text/event-stream` or `?format=sse`, emitting `id: <seq>`, `event: <event_type>`, `data: <json>` and closing immediately without holding open connections).
- **Idempotent Append (`stream_idempotency`)**:
  - Deduplicates per `(run_id, idempotency_key)` with `PRIMARY KEY (run_id, idempotency_key)`. Duplicate keys return `200` with `duplicate: true` and the original `seq` without inserting a second row into `events`. New appends return `201`.
  - **Operator route**: `POST /runs/{id}/stream/append` requires console operator authentication (`dagblood.console.check_auth`: `loopback`, `basic`, `forward`, or disabled `503`; `readonly` returns `403`, missing/bad credentials return `401`). Accepts `idempotency_key` in the JSON body or `Idempotency-Key` header.
  - **Worker route**: `POST /v1/tasks/{id}/stream/append` is Protocol `v2`-only (`require_protocol_v2`, absent/`v1`/unknown returns `400`) and guarded by `store.verify_claim_fence` (stale, missing, empty, or malformed `claim_epoch`/`dispatch_nonce` returns `409` with zero writes to `events` or `stream_idempotency`).
- **Retention Watermark & Expiry (`410`)**:
  - Each run carries `retained_min_seq` (`set_run_retained_watermark(run_id, min_seq)`). When `retained_min_seq > 0` and a client requests `after_seq < retained_min_seq`, the host appends a `"stream.cursor_expired"` event into unified `events` and returns `410 Gone` (`error: "stream_cursor_expired"`) with `retained_min_seq` and `requested_after_seq`.
- **Fork Lineage**:
  - Child runs carry `parent_run_id` and `parent_seq` (`set_run_fork_lineage(run_id, parent_run_id, parent_seq)`). `GET /runs/{id}/stream` exposes lineage in JSON (`lineage.parent_run_id`, `lineage.parent_seq`), HTTP headers (`X-Dagblood-Parent-Run`, `X-Dagblood-Parent-Seq`), and SSE comment lines without mixing parent events into the child stream.
- **Scrubbing & Console**:
  - Stream payloads, telemetry (`/console/api/live`, `/events/stream`), and `/console/runs/{id}` recursively strip `dispatch_nonce`, `approval_token`, `token`, `nonce`, `secret`, and `password` fields and redact stored secret values via `dagblood.store.redact_text`.
  - `/console/runs/{id}` renders a **Stream** panel with `data-stream-resume-seq`, `next_seq`/`Last-Event-ID`, `retained_min_seq`, fork lineage when present, and recent scrubbed stream events; `/console/storage` includes `stream_idempotency`.

## Snapshots, Content-Addressed Blobs & Retention (`src/snapshots.blood`)

`dagblood.snapshots` adds durable content-addressed binary blobs, multipart checkpoint snapshots, side-effect-free restore, and SQLite-only terminal-run retention pruning.

- **Configuration (validated fail-fast before listen in `main.blood`)**:
  - `DAGBLOOD_DATA_DIR` — directory for content-addressed blob storage. Defaults to `<dirname(db_path)>/dagblood-data` (or `./dagblood-data` for bare filenames / `:memory:`). Persisted in `app_settings("dagblood_data_dir")`.
  - `DAGBLOOD_RETENTION_KEEP_EVENTS` — non-negative integer `N` (default `500`). Invalid values fail fast at startup before binding the HTTP listener. Persisted in `app_settings("dagblood_retention_keep_events")`.
  - `app_settings("retention_pruned_events_total")` — cumulative count of pruned event rows, initialized to `"0"` after migration and incremented on every prune (exported by T14 metrics as `dagblood_retention_pruned_events_total`).
- **Content-Addressed Blobs (`blobs`)**:
  - Binary payloads are hashed with `std.hash.blake3` (64 lowercase hex characters) and stored at `<data_dir>/blobs/<first2>/<hash>` with POSIX mode **`0600`** (`open_mode_os(..., 0o600)` + `std.sys.set_file_mode(fd, 0o600)`), written atomically via temp file + rename.
  - Identical bytes deduplicate automatically to a single blob row and file.
  - `get_blob(data_dir, hash)` validates strict 64-hex hash format, refuses symlinks (`read_regular_bounded_nofollow`), checks expected `rel_path`, and verifies the BLAKE3 digest on read.
- **Multipart Checkpoints & Restore (`run_snapshots`, `snapshot_blob_refs`)**:
  - `save_multipart_checkpoint(data_dir, run_id, step_id, kind, state_json, parts)` redacts `state_json` via `dagblood.store.redact_text`, writes named binary parts as `0600` blobs, allocates a monotonic per-run `revision`, stores refs in `snapshot_blob_refs`, and emits `"snapshot.saved"`.
  - `restore_run_from_snapshot(data_dir, run_id, revision)` verifies/loads binary parts and restores `runs.output_json` / `step_states` checkpoint data **without re-running workflow initialization side effects** or altering execution statuses; emits `"snapshot.restored"`.
- **Terminal-Run Retention & Prune (SQLite-only)**:
  - Runs strictly on terminal runs (`completed`, `failed`, `cancelled`, `timed_out`) — active/pending/queued/running/paused runs are never pruned.
  - Automatically invoked on terminal commit (`finalize_run` in `src/engine_advance.blood` and `cancel_run` in `src/engine.blood`) using only `sql.Db` (no `std.sys.Fs` added to `advance_run`/`tick_once`).
  - Before deleting any row, preserves a `kind = 'terminal'` snapshot in `run_snapshots` capturing run output and step states.
  - Keeps only the last `N` `events` (by `seq DESC`) and last `N` `task_logs` (by `id DESC`) per terminal run. When events are pruned, advances `runs.retained_min_seq` via `dagblood.streams.set_run_retained_watermark` so stale stream cursors expire with `410 stream_cursor_expired`.
  - **Never deletes `audit_log` or `step_states`.**
- **REST API, CLI & Console**:
  - `GET /runs/{id}/snapshots` — list snapshots and multipart blob metadata for a run (`404` if run missing; redacted)
  - `GET /v1/storage/blobs` — list content-addressed blob metadata plus `blob_count`, `total_bytes`, `data_dir`, `retention_keep_events`, and `retention_pruned_events_total`
  - `POST /v1/storage/prune` — operator-authenticated manual prune (`dagblood.console.check_auth`; `readonly` -> `403`, unauth -> `401`/`503`), optional `{"keep_events": N, "min_blob_age_ms": M}` body (`400` if negative/invalid), runs refcount-aware orphan blob GC returning `pruned_blobs`, and records operator `audit_log`
  - `dagblood storage stats|prune` — CLI counterparts
  - `/console/storage` — preserves the SQLite table row-count overview (via `store.all_table_names()`, 40 tables) and adds blob/retention KPIs, a recent blobs table, and a labelled manual prune form (disabled in `readonly` mode).
- **Honest limits**: Blob storage is local POSIX filesystem (`0600`) with operator-triggered refcount-aware GC via `POST /v1/storage/prune` (no automatic background GC timer or cross-node object-store replication).


## Per-Run Workspace & Artifacts (`src/workspace.blood`)

`dagblood.workspace` provides isolated per-run filesystem workspaces under `<data_dir>/workspaces/<run_id>` with validated initial seeds, quota enforcement, OS-level symlink containment, snapshot recovery, and bounded artifact serving.

- **Configuration (validated fail-fast before listen in `main.blood`)**:
  - `DAGBLOOD_WORKSPACE_QUOTA_BYTES` — default `67108864` (64 MiB). Invalid/negative values fail fast before binding the HTTP listener. Persisted in `app_settings("dagblood_workspace_quota_bytes")`.
  - `DAGBLOOD_ARTIFACT_WAIT_MS` — default `5000` (5 seconds). Invalid/negative values fail fast before binding the HTTP listener. Persisted in `app_settings("dagblood_artifact_wait_ms")`.
- **Workflow Seed Files & Quota (`WorkflowDef.workspace`)**:
  - Workflows may declare an optional `workspace` object with `quota_bytes` (non-negative integer) and `initial_files` (`[{path, content}]`).
  - `dag_validate` rejects negative quotas, duplicate seed paths, over-quota seed totals, and any path failing T5's `dagblood.policy.validate_path_containment("", path)` fail-fast before persisting the workflow.
  - `POST /runs` accepts an optional per-run quota override (`workspace_quota_bytes` or `workspace.quota_bytes`; `< 0` rejected with `400`) persisted on `runs.workspace_quota_bytes`.
  - Effective quota precedence: `runs.workspace_quota_bytes (> 0)` > workflow `workspace.quota_bytes (> 0)` > `app_settings("dagblood_workspace_quota_bytes")` (`67108864`).
  - `engine.start_run` stays SQLite-only (records initial seed metadata in `workspace_files`); `POST /runs` materializes seed files to disk afterward via `materialize_run_workspace`.
- **Path & Symlink Containment**:
  - Every workspace and artifact path passes T5's `dagblood.policy.validate_path_containment` first (no parallel string logic), then walks every existing segment from `<ws_root>` down to target with `std.sys.Fs.lstat` rejecting `.Symlink` immediately (`403 workspace_path_escape`), verifies `std.sys.Fs.resolve` stays strictly inside resolved `<ws_root>`, and reads files with `read_regular_bounded_nofollow`.
- **Quota Enforcement, Snapshots & Recovery**:
  - Before writing `<rel_path>`, projects `used_bytes - prev_file_bytes + new_bytes.len()`. If `quota > 0 && projected > quota`, emits `"workspace.quota_rejected"` into unified `events` and returns `413 workspace_quota_exceeded` with zero file/DB mutation.
  - Writes files atomically with POSIX mode `0600`, stores BLAKE3 content-addressed blobs via `dagblood.snapshots.put_blob`, records `producing_step_id`, emits `"workspace.file_written"`, and saves a `kind = "workspace"` multipart checkpoint via `dagblood.snapshots.save_multipart_checkpoint`.
  - `restore_run_workspace(data_dir, run_id, revision)` restores committed workspace files and `workspace_files` metadata from snapshot blobs onto disk without mutating `runs.output_json` or `step_states`.
- **REST API & Bounded Artifact Wait**:
  - `PUT /v1/tasks/{id}/workspace/*path` — v2-only (`400`) + shared claim-fence verification (`409`, zero side effects). Accepts either JSON body (`{protocol_version, claim_epoch, dispatch_nonce, content, content_base64?}`) or fence headers (`X-Dagblood-Protocol-Version`, `X-Dagblood-Claim-Epoch`, `X-Dagblood-Dispatch-Nonce`) with raw body bytes.
  - `GET /v1/tasks/{id}/workspace/*path` — v2-only (`400`) + shared claim-fence verification (`409`) via headers or query params.
  - `GET /runs/{id}/workspace` — list committed workspace files and quota/usage summary (`404` if run missing).
  - `GET /runs/{id}/workspace/*path` — download a committed workspace file with `ETag` / `If-None-Match` (`304 Not Modified`) fast-path (`403` escape, `404` missing; UTF-8 text responses are redacted).
  - `GET /runs/{id}/artifacts/*path` — bounded artifact wait on the producing step (`?step_id=` optional) with `ETag` / `If-None-Match` (`304 Not Modified`): `200` committed bytes when completed/static, `409 artifact_producer_failed` when failed/cancelled/timed_out/skipped, `504 artifact_wait_timeout` when `DAGBLOOD_ARTIFACT_WAIT_MS` expires, `404` missing. **Never serves partial/uncommitted bytes.**
- **Console**: `/console/runs/{id}` renders a **Workspace / Artifacts** section with quota usage (`used / quota`), file count, committed files table in `.tbl-scroll` with File/Artifact download links, and empty state. `/console/storage` includes `workspace_files`.


## Run Governance (`src/governance.blood`, `src/sg_bridge.blood`)

`dagblood.governance` builds five operator-authenticated governance primitives on top of `pkg/stategraph` (`stategraph.revert_run_raw`, `stategraph.inspect_lineage`, `stategraph.validate_boundary`, `stategraph.trace_revision_chain`) bridged to dag.blood's unified SQLite database through `dagblood.sg_bridge`:

- **Boundary Migration (`POST /runs/{id}/migrate`, CLI `dagblood run migrate <id> <def_hash>`)**:
  - Migrates a non-terminal run (`409` if terminal, `404` if run or revision missing) to a pinned `workflow_def_revisions.def_hash`.
  - Enforces a clean step boundary: refuses with `409 migration_mid_step_refused` if any step is `running`/`claimed`/`waiting`/`retrying` or any task in `task_queue` is `claimed` (old `def_hash` untouched, no queued migration).
  - Validates same-workflow `def_hash` (`409 migration_workflow_mismatch`) and state/schema compatibility against the target `WorkflowDef` (persisted step existence, step kind match, target `input_schema` and completed step `output_schema`); refuses with `409 migration_incompatible_state` if incompatible.
  - Updates `runs.def_hash`, inserts newly added steps as `pending`, tightens stricter target quotas, records a StateGraph checkpoint in `sg_runs`/`sg_checkpoints`, emits `"run.migrated"`, and writes `"governance.migrate"` to `audit_log`.
- **Persistent Pause / Resume (`POST /runs/{id}/pause`, `POST /runs/{id}/resume`, CLI `dagblood run pause <id>` / `dagblood run resume <id>`)**:
  - Persists `runs.paused = 1` / `runs.paused_at_ms` in SQLite.
  - While paused, `engine.advance_run` skips dispatching new steps, `engine.redispatch_agent_loop` defers loop re-dispatch, and `engine.tick_once` skips firing timers belonging to paused runs (leaving timers `fired = 0`).
  - Already-running fenced completions (`complete_step`, `fail_step`, `continue_agent_loop`) continue to succeed cleanly without dispatching downstream steps until resumed.
  - Resume clears `runs.paused = 0`, records `"run.resumed"` / `"governance.resume"`, and restarts `advance_run`.
- **Non-Destructive Revert (`POST /runs/{id}/revert`, CLI `dagblood run revert <id> <revision>`)**:
  - Calls `stategraph.revert_run_raw` through `dagblood.sg_bridge` to append a **new head revision** on the same run referencing the target revision's captured state (`{def_hash, output_json, step_states}`), preserving **all** prior `sg_checkpoints` revisions and `events` history untouched.
  - Refuses with `409 revert_mid_step_refused` if a step is currently `running` or `claimed`.
  - Applies the reverted snapshot back onto `runs` and `step_states`, restores workspace snapshot (`revert_run_with_workspace`), emits `"run.reverted"`, and records `"governance.revert"` in `audit_log`.
- **Time-Travel Fork (`POST /runs/{id}/fork`, CLI `dagblood run fork <id> <revision>`)**:
  - Creates a new child run from any historical revision with `parent_run_id` / `parent_seq` lineage, optional same-workflow `target_def_hash` / `input_override_json`, copied `step_effects` for completed steps, and zero-copy shared `workspace_files` rows (`fork_run_with_workspace`).
  - Emits `"run.forked"` and records `"governance.fork"` in `audit_log` (returns `201`).
- **Fenced Env-Gated Simulate-Crash (`POST /runs/{id}/simulate-crash`, CLI `dagblood simulate-crash <id> <epoch> <nonce>`)**:
  - **Dev/test only — disabled by default.** Set `DAGBLOOD_ALLOW_SIMULATE_CRASH=true` explicitly in development or test environments only (never enable in production). Invalid non-boolean values fail fast before listen in `main.blood`.
  - When disabled (`false`/unset), immediately returns `403 simulate_crash_disabled` with zero side effects.
  - When enabled, requires explicit current `claim_epoch > 0` and non-empty `dispatch_nonce`, validated via `store.verify_claim_fence` (missing/malformed/stale -> `409`, zero side effects).
  - On valid match, reclaims the active claimed task lease back to `pending`, rotates `claim_epoch` + `dispatch_nonce` on `task_queue` and `step_states` (invalidating the old worker's fence), emits `"run.crash_simulated"`, and records `"governance.simulate_crash"` in `audit_log`. Raw `dispatch_nonce` values are **never** echoed in responses, events, audit rows, or console HTML.
- **Console (`/console/runs/{id}`) & Auth**:
  - All 6 REST endpoints require operator write auth (`readonly` -> `403`, unauth -> `401`/`503`).
  - `/console/runs/{id}` renders a **Governance** tab showing paused state badge, current `def_hash`, revision lineage table (`.tbl-scroll`) with row-level `Revert`/`Fork` buttons, Migrate revision `<select>` + `<datalist>`, Pause/Resume controls (disabled in `readonly` mode), and the env-gated Simulate Crash form tucked inside a collapsed danger-zone `<details>` (hidden/disabled unless `allow_simulate_crash` is `true`, and never prefills `dispatch_nonce` from DB).

## Metering & Quotas (`src/metering.blood`)

`dagblood.metering` extends the shared `usage_ledger` table (`id, run_id, workflow_name, step_id, iteration, tokens, cost, bytes, calls, source, created_at_ms`) with attributed rollups, workflow/run quotas, and `agent_loop` budget warn/force enforcement — with **no duplicate counters, no second ledger table, and no separate audit table**.

- **Fuel definition**: `fuel` counts cumulative agent-loop iterations (`step_states.iteration`) plus recorded host model/tool calls (`usage_ledger.calls`). **Fuel is strictly call/effect/iteration counters, never CPU or VM instructions.**
- **Attributed counters**:
  - Host tool invocations (`src/tools.blood` `stage_metering_hook`) record `calls = 1`, payload `bytes`, and `source = "tool:<name>@<version>"` (plus pre-flight `quota_calls` enforcement before outbound transport).
  - Host model effects (`src/effects.blood` for non-replayed `surface = "model"` rows) record `calls = 1`, result `bytes`, and `source = "effect:model"`.
  - Workers report fenced token/cost/byte/call consumption via `POST /v1/tasks/{id}/usage` (`source = "worker"`).
- **`WorkflowDef.quotas` & run-start override**:
  - Workflows accept optional `quotas: { tokens, cost, calls, bytes }` (`0` / `0.0` = unlimited). Negative or NaN values fail fast with `422` and persist zero workflow rows.
  - `POST /runs` accepts optional `quotas: { tokens?, cost?, calls?, bytes? }` (`400` on negative/malformed values). The effective run quota persisted on `runs` (`quota_tokens`, `quota_cost`, `quota_calls`, `quota_bytes`) is always the **stricter (`min`)** of workflow quota and run-start override for each dimension (treating `0` as unlimited).
- **`agent_loop` `budget_warn_at` / `budget_force_at`**:
  - Validated fail-fast in `dag_validate` (non-negative; when both positive, `budget_warn_at <= budget_force_at`).
  - `budget_warn_at`: emits `"budget.warn"` into unified `events` **exactly once** per `(run_id, step_id)`.
  - `budget_force_at`: emits `"budget.force_stop"`, force-stops the step and run (`failed`), cancels pending/claimed tasks and timers, refuses further dispatch, and returns `429 budget_force_stopped`.
  - Exceeding any positive effective run quota emits `"quota.exceeded"`, stops the run, and returns `429 quota_exceeded`.
- **REST API, CLI & Console**:
  - `POST /v1/tasks/{id}/usage` — Protocol `v2`-only (`400` on absent/`v1`) and guarded by `store.verify_claim_fence` (`409` on stale/missing/malformed fence with zero `usage_ledger` or `events` writes). Returns `200` with attributed totals, effective quotas, and budget status, or `429` on `budget_force_stopped` / `quota_exceeded`.
  - `GET /usage` — optional `?run_id=`, `?workflow=`, `?step_id=` filters returning `totals` (incl. `iterations` and `fuel`), `by_workflow`, `by_run`, `by_step`, `by_iteration`, and recent `budget_warnings`.
  - `dagblood usage` — CLI counterpart (`--run-id`, `--workflow`, `--step-id`, `--json`).
  - `/console/usage` — sidebar link after `Policies`, KPI cards (`Tokens`, `Cost`, `Bytes`, `Calls`, `Fuel`, `Budget Warnings`), section jump pills, `.tbl-scroll` attributed breakdown tables, empty-state `dagblood usage --json` CTA, and recent budget/quota events (honours `loopback`, `basic`, `forward`, `disabled-503`, and `readonly` modes; CSP nonce and `datastar.lint` clean; zero secrets exposed).

## Discovery Catalog & MCP Adapters (`src/catalog.blood`, `src/mcp.blood`)

`dagblood.catalog` exposes the SQLite-backed runtime discovery catalog, and `dagblood.mcp` provides env-only MCP server import projection and a thin JSON-RPC 2.0 MCP export adapter.

- **Env-only MCP server configuration (`DAGBLOOD_MCP_SERVERS`)**:
  - Read **only** in root `main.blood`, validated fail-fast (`parse_and_validate_mcp_servers_json`) before `http.listen_on`, and persisted in `app_settings("dagblood_mcp_servers")`.
  - There is **no** workflow-declaration path for MCP servers.
  - Format: JSON array of `{ "name": "<server>", "url": "http(s)://...", "tools": [{ "name": "<tool>", "version": "1.0.0"?, "description"?, "input_schema"?, "result_schema"?, "middleware"? }] }`.
  - Rejects malformed JSON, non-array roots, invalid/duplicate server or tool names, non-`http://`/`https://` URLs, shell/stdio fields (`command`/`cmd`/`args`), invalid transports, and invalid middleware fail-fast.
- **Import projection (`sync_mcp_servers_to_tools`)**:
  - Projects declared MCP server tools into immutable `tools_revisions` (`<server>.<tool>`, `transport_kind = "mcp"`, `commands_json` holding `{"transport":"mcp","server":"...","url":"...","tool_name":"..."}`, `options_json`/`result_schema_json` populated) via `dagblood.tools.register_tool`.
  - Every imported MCP invocation runs strictly through `dagblood.tools.invoke_tool` (`policy.allow` -> `tool.stage.middleware` -> `effect.replayed` lookup -> `secret.revealed` / `tool.stage.secrets` -> transport + `mcp.call` + `effect.recorded` / `tool.stage.effect_journal` -> `tool.stage.metering` -> `tool.invoked`).
- **Runtime discovery catalog & task context injection**:
  - `GET /v1/catalog` lists all `tools` (including MCP-imported tools), `workflows` (with `input_schema` and `steps`), and `sub_workflows` (with `input_schema` and `def_hash`), returning `ETag: "<catalog_hash>"` with `If-None-Match` (`304 Not Modified`) support.
  - `dagblood catalog` — CLI counterpart (`--json`).
  - `enqueue_task_step` in `src/engine_advance.blood` injects a compact redacted `catalog` JSON payload into queued tasks, exposed as `TaskContext.catalog_json` (default `"{}"` for v1 worker compatibility) in `src/worker.blood`.
  - `POST /v1/catalog/invoke` accepts `{ "kind": "tool"|"workflow", "name": "...", "version"?: "...", "args"?: {...}, ... }`. Tool calls route strictly through `dagblood.tools.invoke_tool`; workflow calls verify existence (`404`), pass through `dagblood.authority.enforce`, start the run via `engine.start_run`, and drain host tool tasks.
- **JSON-RPC 2.0 MCP export (`POST /mcp`)**:
  - Thin adapter enforcing operator auth (`console.check_auth`: `loopback`, `basic`, `forward`, or disabled `503`; `readonly` returns `403` on mutating calls) and passing every `tools/call` strictly through `dagblood.authority.enforce` (denied calls emit `policy.deny` and return JSON-RPC error `-32003`).
  - Supports `initialize`, `tools/list`, and `tools/call` for `workflows.list`, `workflows.start`, `runs.list`, `runs.get`, `approvals.resolve`, and registered catalog tools (delegated through `dagblood.tools.invoke_tool`). Emits redacted `"mcp.call"` events into unified `events` and records operator `audit_log` entries on mutating calls.
- **Console (`/console/catalog`)**:
  - Flat sidebar link after `Usage`, catalog KPIs (`Tools`, `MCP Tools`, `Workflows`, `Sub-Workflows`), labelled Dynamic Invoke form (`<label for=...>`, `aria-label`, `role="status"` result box; disabled/`403` in `readonly` mode), and `.tbl-scroll` tables for tools (with row-level `Invoke` pre-fill and `Copy name@ver`), workflows, sub-workflows, and configured env MCP servers (CSP nonce, `focus-visible`, `datastar.lint` clean, zero secrets exposed).

## Durable Futures (`src/futures.blood`)

`dagblood.futures` extends the existing `wait_for_event` (`WaitForEventConfig`) and `sub_workflow` (`SubWorkflowConfig`) step types with durable `wait_all` and `wait_any` semantics backed by SQLite table `step_futures` (`PRIMARY KEY (run_id, step_id, future_name)` with index `idx_step_futures_child` on `child_run_id`).

- **Configuration & Fail-Fast Validation (`src/dag.blood`, `src/dag_validate.blood`)**:
  - Existing single-target fields (`signal` on `wait_for_event`, `workflow` on `sub_workflow`) remain 100% backward-compatible.
  - Multi-target fields add `signals: Vec<str>` / `workflows: Vec<str>` and `wait_mode: "all" | "any"` (default `"all"` when empty or omitted).
  - Validation fails fast (`422`, zero persisted workflow) when both single and list fields are set, when neither is set (including empty `[]`), when any target name is blank or duplicated, or when `wait_mode` is unknown.
- **Persistence, Resolution & Side-Effect Guarantees**:
  - **`wait_all`**: persists one `step_futures` row per named signal or child sub-workflow, accepts already-arrived signals and late arrivals across process restarts, and completes the parent step only when every row is `resolved`. Step output is a JSON object keyed by `future_name`.
  - **`wait_any`**: completes the parent step **exactly once** on the first resolved future (guarded atomically on `step_states.status = 'waiting'`), with output `{"wait_mode":"any","winner":"<name>","payload":...}`. Sibling futures and child sub-workflows are **never cancelled**; late completions still update their own `step_futures` row and emit `future.resolved` without re-completing the parent step.
  - **Timeout & Cancellation**: existing `wait_timeout` / `step_timeout` timers mark pending `step_futures` rows `timed_out` and emit `future.timed_out`; `cancel_run` marks pending rows `cancelled` and emits `future.cancelled`.
- **REST API & Console**:
  - `GET /runs/{id}/futures` — returns the run's redacted `step_futures` rows ordered by `(step_id, future_name)` (`404` if run missing).
  - `/console/runs/{id}` — renders a **Futures** tab showing `step_id`, `future_name`, `future_kind`, `wait_mode`, status badge, linked `child_run_id`, resolved timestamp, and 1-click inline **Send Signal** buttons inside pending signal future rows (`.tbl-scroll`, CSP nonce, `datastar.lint` clean, zero secrets). `step_futures` row counts are also listed in `/console/storage`.

## Prometheus Governance Metrics

`GET /metrics` exports 12 governance metrics derived directly from SQLite state alongside the existing workflow/run/queue metrics:

| Metric | Type | SQLite Source |
| --- | --- | --- |
| `dagblood_policy_decisions_total` | counter | `COUNT(*)` from `events` where `event_type IN ('policy.allow', 'policy.deny')` |
| `dagblood_tool_invocations_total` | counter | `COUNT(*)` from `events` where `event_type = 'tool.invoked'` |
| `dagblood_secret_reveals_total` | counter | `COUNT(*)` from `events` where `event_type = 'secret.revealed'` |
| `dagblood_effect_replays_total` | counter | `COUNT(*)` from `events` where `event_type = 'effect.replayed'` |
| `dagblood_stream_expired_total` | counter | `COUNT(*)` from `events` where `event_type = 'stream.cursor_expired'` |
| `dagblood_blobs_total` | gauge | `COUNT(*)` from `blobs` |
| `dagblood_retention_pruned_events_total` | counter | `app_settings` key `'retention_pruned_events_total'` (default `0`) |
| `dagblood_workspace_quota_rejections_total` | counter | `COUNT(*)` from `events` where `event_type = 'workspace.quota_rejected'` |
| `dagblood_governance_actions_total` | counter | `COUNT(*)` from `audit_log` where `action LIKE 'governance.%'` |
| `dagblood_usage_total` | counter | `COALESCE(SUM(calls), 0)` from `usage_ledger` |
| `dagblood_mcp_calls_total` | counter | `COUNT(*)` from `events` where `event_type = 'mcp.call'` |
| `dagblood_futures_total` | gauge | `COUNT(*)` from `step_futures` |

## Honest Limits

- **Secrets & blobs at rest**: Local SQLite DB, sidecars, blobs, and workspace files use POSIX `0600` permission restriction only — there is **no** application-layer encryption, **no** `DAGBLOOD_SECRET_KEY`, and **no** automatic background GC timer or cross-node object-store replication (orphan blobs are reclaimed via explicit `POST /v1/storage/prune`).
- **Effect journal remote-write caveat**: The journal prevents duplicate replays *after* an outcome is durably persisted in SQLite. If a process crashes *after* a remote API accepts a write and *before* the response is saved locally, remote endpoints must still enforce peer idempotency keys.
- **Fuel accounting**: `fuel` counts agent-loop iterations (`step_states.iteration`) plus host model/tool calls (`usage_ledger.calls`), **not** CPU time or VM instructions.
- **Runtime defaults**: `DAGBLOOD_ARTIFACT_WAIT_MS=5000`, `DAGBLOOD_RETENTION_KEEP_EVENTS=500`, `DAGBLOOD_WORKSPACE_QUOTA_BYTES=67108864` (64 MiB), `DAGBLOOD_DATA_DIR=<dirname(db_path)>/dagblood-data`.
- **MCP transport boundary**: MCP integration supports HTTP/HTTPS JSON-RPC 2.0 transport only — **no** host shell, `stdio`, or `exec` transports are allowed.


