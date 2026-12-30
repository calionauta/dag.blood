# dag.blood

**Durable DAG & cyclic-graph workflow engine and AI agent governance runtime in a single native Blood binary — backed by one ACID pure-Blood SQLite database and an embedded Datastar v1 Mission Control console.**

`Blood 0.0.28` · `Single Native Binary (~14 MB)` · `Pure-Blood SQLite (WAL)` · `Zero External Brokers` · `11 Step Types` · `6 Trigger Kinds` · `18-View Mission Control` · `MCP + OpenAPI 3.1 + Prometheus`

## Table of Contents

- **[Mission Control Dashboard](#mission-control-dashboard)**
- **[Why dag.blood](#why-dagblood)** — [SQLite ACID Orchestration](#single-file-acid-orchestration-on-sqlite) · [Standalone or Embedded](#standalone-server-or-embedded-in-your-blood-binary) · [AI Agent Governance](#built-in-ai-agent-governance)
- **[Architecture & Tech Stack](#architecture--tech-stack)**
- **[Capabilities at a Glance](#capabilities-at-a-glance)** — [11 Step Types](#11-step-types) · [6 Trigger Kinds](#6-trigger-kinds) · [Core Engine](#core-engine--reliability-guarantees) · [18-View Console](#mission-control-console-18-views)
- **[Quickstart](#quickstart)** — [Build & Run](#build--run) · [CLI Cheatsheet](#cli-cheatsheet) · [`WorkflowBuilder` DSL](#fluent-workflowbuilder-dsl-blood)
- **[Embedding in Blood Applications](#embedding-in-blood-applications)** — [Standalone `stategraph.blood`](#1-standalone-cyclic-stategraph-calionautastategraphblood--ready-via-git) · [Full `pkg/dagblood` Engine](#2-full-dagblood-engine-pkgdagblood--ready-via-git) · [Toolchain Upgrades](#upgrading-blood-toolchains--lockfiles)
- **[For LLM Agents](#for-llm-agents)** — [Runtime Discovery Order](#recommended-runtime-discovery-order) · [Repository Map](#repository-map) · [HTTP Status & Error Contract](#http-status--error-contract)
- **Technical & Governance Reference**
  - [Environment Variables](#environment-variables) · [Worker Protocol v2 & Claim Fence](#worker-protocol-v2-and-claim-fence) · [Authority Kernel](#authority-kernel) · [Opaque Secrets](#opaque-secrets) · [Tool Registry](#tool-registry)
  - [Policy Middleware & Shared Metering](#policy-middleware--shared-metering) · [Effect Journal](#effect-journal) · [Durable Streams](#durable-streams) · [Snapshots, Blobs & Retention](#snapshots-content-addressed-blobs--retention) · [Per-Run Workspace & Artifacts](#per-run-workspace--artifacts)
  - [Run Governance](#run-governance) · [Metering & Quotas](#metering--quotas) · [Discovery Catalog & MCP Adapters](#discovery-catalog--mcp-adapters) · [Durable Futures](#durable-futures) · [Prometheus Metrics](#prometheus-governance-metrics) · [Honest Limits](#honest-limits)
- **[Origins & Inspirations](#origins--inspirations)**

---

## Mission Control Dashboard

`dag.blood` embeds a realtime **Datastar v1.0.5** hypermedia console directly inside the compiled binary (zero external CDNs, per-response `Content-Security-Policy` nonce with zero `'unsafe-eval'`), powered by [`calionauta/datastar.blood`](https://github.com/calionauta/datastar.blood) `v0.12.1` (`path: "pkg/datastar"`), Blood's official `html` package, [`calionauta/web.blood`](https://github.com/calionauta/web.blood) `v0.3.2`, and [`calionauta/live.blood`](https://github.com/calionauta/live.blood) `v0.1.6` over a push-first `http.Exchange` + `http.SseHub` runtime (zero browser polling intervals).

![dag.blood Mission Control Dashboard](assets/console-dashboard.png)

<table>
  <tr>
    <td width="50%" valign="top">
      <img src="assets/console-dag-explorer.png" alt="Live DAG Explorer, Latency Histogram, Step Types, Task Queue, and Configured Triggers" />
      <p><sub><b>Live DAG Explorer &amp; Operations</b> — interactive topological SVG DAG with <code>on_failure</code> arcs, latency histogram, step-type breakdown, 1-click task controls, and trigger dispatch.</sub></p>
    </td>
    <td width="50%" valign="top">
      <img src="assets/console-run-detail.png" alt="Run Detail Debugger with live DAG and Stream, Effects, Futures, Workspace, and Governance tabs" />
      <p><sub><b>Run Detail Debugger</b> — live step state graph, inline approval actions, and 5 live-counted tabs (<code>Stream</code>, <code>Effects</code>, <code>Futures</code>, <code>Workspace</code>, <code>Governance</code>) with resumable <code>EventSource</code> + <code>Last-Event-ID</code> push tailing.</sub></p>
    </td>
  </tr>
</table>

Highlights: compact 4-group 18-link sidebar (collapsible mobile drawer), `⌘K` Command Palette, zero-reload partial SSE navigation (`popstate`-aware), push-first SSE streams (`/console/ds/live`, `/console/live?codec=datastar|native`, `/runs/{id}/stream?format=sse&follow=1`, `/events/stream?follow=1`), synchronous `<title>` patching, slide-over Trigger & Schedule Studio, guided Authority Grant Builder with dry-run Policy Simulator, and `loopback`, `basic`, `forward`, disabled-`503`, and `readonly` modes.

---

## Why dag.blood

### Single-File ACID Orchestration on SQLite

Instead of coordinating separate message brokers, key-value stores, schedulers, and audit databases, `dag.blood` stores **every workflow, queue, governance, and observability primitive in one pure-Blood SQLite database (38 tables)**:

- **Zero split-brain**: Claiming a task, rotating its `claim_epoch` / `dispatch_nonce` write fence, enforcing concurrency/rate limits, and appending to the unified `events` log happen in **one ACID transaction** (`sql.Db.begin(.Immediate)` / savepoint-safe `sql.InTx`).
- **Tuned for concurrent durability**: WAL mode, `busy_timeout = 5000`, `synchronous = NORMAL`, `temp_store = MEMORY`, and 20 idempotent hot-path indexes.
- **Trivial operations & backup**: One `0600` database file (plus optional `0600` local blob/workspace directory). Zero broker clusters to provision, monitor, or upgrade.
- **Deterministic tests**: The exact same engine, schema, and governance kernel run over `:memory:` SQLite with zero mocks.

### Standalone Server or Embedded in Your Blood Binary

- **Standalone daemon**: Compile once and run `./dagblood serve` for the push-first `http.Exchange` API (`DagBloodExchange` + `http.SseHub.Memory`), MCP endpoint, timer/cron scheduler, wake-aware host tool drainer, and Mission Control console in one process.
- **In-process, zero external service**: Embed [`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) (`path: "pkg/stategraph"`, `deps: []`, `caps: []`) or the full [`pkg/dagblood`](pkg/dagblood/) engine (`dagblood.store`, `dagblood.engine`, `dagblood.worker.TaskHandler`, `dagblood.testing`) directly inside another Blood binary via `.Git` — no separate service required. Compose `dagblood.console` and `dagblood.http` (`dagblood.api.DagBloodApp` / `DagBloodExchange`) only if you want the web console or HTTP server. See [Embedding in Blood Applications](#embedding-in-blood-applications) for compiler-verified setups.

### Built-In AI Agent Governance

AI workflows get production guardrails as runtime primitives rather than prompt instructions:

- Deny-by-default **capability authority cards** with narrowing and cascade revocation.
- **Opaque revision-pinned secrets** (`secret://<name>@<rev>`) with generation-cached `[REDACTED]` scrubbing across DB, API, SSE, and console HTML.
- **Idempotent effect journal** with first-write-wins record/replay across worker calls, host HTTP/MCP tools, and `agent_loop` model dispatches.
- **Host-enforced policy middleware** (`env -> workflow -> tool`) for approvals, redaction, rate limits, path containment, and token/cost/call/byte budgets.
- **Time-travel governance**: persistent pause/resume, boundary migration, non-destructive revert, and lineage-preserving fork.
- **Fuel/quota metering**, quota-enforced per-run workspaces, resumable streams, durable `wait_all`/`wait_any` futures, MCP JSON-RPC 2.0, OpenAPI 3.1, and Prometheus metrics.

---

## Architecture & Tech Stack

```mermaid
flowchart LR
    subgraph Ingress["Ingress & Clients"]
        REST["REST API & CLI (--json)"]
        HOOKS["Webhooks / Events / /api/*"]
        MCP["MCP JSON-RPC 2.0 (/mcp)"]
        UI["Mission Control (/console/)"]
        WRK["Workers (Protocol v2)"]
    end

    subgraph Runtime["Single Native Blood Binary (dagblood)"]
        API["http.Exchange + http.SseHub (DagBloodExchange)"]
        ENG["DAG Engine, Triggers & Scheduler"]
        GOV["Authority · Secrets · Tools · Policy · Metering"]
        SG["Cyclic StateGraph (stategraph.blood v0.2.4)"]
        DS["Datastar v1.0.5 + live.blood Push SSE"]
    end

    subgraph Storage["Local ACID Storage (0600)"]
        DB[("SQLite WAL (38 tables)")]
        BLOBS["BLAKE3 Blobs & Per-Run Workspaces"]
    end

    REST --> API
    HOOKS --> API
    MCP --> API
    UI --> DS --> API
    WRK --> API

    API --> ENG
    API --> GOV
    ENG --> GOV
    ENG --> SG
    ENG --> DB
    GOV --> DB
    SG --> DB
    GOV --> BLOBS
```

| Layer | Technology | Role |
| --- | --- | --- |
| Language & Runtime | **Blood `0.0.28`** | Ownership-checked native binary, structured concurrency, typed capability services |
| Persistence | **`sql` + `sql.sqlite` / `bsqlite`** | Pure-Blood ACID SQLite (WAL, 38 tables, 20 hot-path indexes, savepoint-safe tx) |
| HTTP & Core Libraries | **`http`, `html`, `schedule`, `graph`, `metrics`** | Built-in pure-Blood packages (`BoundServer`, `Exchange`, `SseHub`, SIMD escaping, `html.Url.parse_local`, cron/tz, `DiGraph.toposort()`, Prometheus) |
| Realtime Console | **[`calionauta/datastar.blood`](https://github.com/calionauta/datastar.blood) `v0.12.1`** | Zero-dep (`path: "pkg/datastar"`, `deps: []`, `caps: []`) Datastar v1 SDK with embedded v1.0.5 bundle (`pkg/lint` in `test_deps`) |
| Asset Fingerprinting | **[`calionauta/web.blood`](https://github.com/calionauta/web.blood) `v0.3.2`** | Zero-dep (`deps: []`, `caps: []`) in-memory BLAKE3 `AssetManifest` and ETag matching |
| Typed Live Streams | **[`calionauta/live.blood`](https://github.com/calionauta/live.blood) `v0.1.6`** | Zero-dep (`deps: []`, `caps: []`) typed SSE wire codecs (`.Datastar` & `.Native`) for `/console/live` |
| Cyclic Graphs | **[`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) `v0.2.4`** | Zero-cap Sans-I/O core (`path: "pkg/stategraph"`, `deps: []`, `caps: []`) + optional `pkg/stategraph-sqlite` |
| AI Agent Example | **[`calionauta/aiconnect.blood`](https://github.com/calionauta/aiconnect.blood) `v0.8.0`** | Offline-tested `examples/durable-ai-agent` bridging `AiObserver`, `ToolOutcome.Pause`, `stategraph`, and `live.blood` |
| External Runtime Deps | **None** | Single binary + SQLite file + optional local blob/workspace directory |

---

## Capabilities at a Glance

### 11 Step Types

| Step Type | Behavior |
| --- | --- |
| `normal` | Dispatches a task to workers (or pinned `tool: { name, version }`) with retries, timeouts, and `skip_if` |
| `agent` | Agent-oriented worker step with catalog context injection and fenced governance hooks |
| `agent_loop` | Iterative checkpointed loop with `max_iterations`, `max_duration`, `loop_delay`, `ContinueWait` parking, and budget warn/force stops |
| `sub_workflow` | Spawns child workflow runs (`workflow` or multi-target `workflows` with `wait_all` / `wait_any`) |
| `map` | Fan-out / fan-in over an array extracted via `items_path` |
| `sleep` | Durable timer pause (`duration`, `until_input_path`, or `cron` + timezone) |
| `wait_for_event` | Parks until a signal (or multi-signal `signals` with `wait_all` / `wait_any`) arrives |
| `approval` | Human-in-the-loop gate with 256-bit single-use transactional CAS token |
| `planner` | Dynamically materializes new DAG steps at runtime |
| `respond` | Synchronous durable HTTP response for `/api/*` endpoints |
| `state_graph` | Checkpointed SQLite-only cyclic graph step with reachability validation, `pause_before`, and `max_steps` |

### 6 Trigger Kinds

| Kind | Entry / Mechanism |
| --- | --- |
| `cron` | Scheduled via `schedule` + timezone offsets with atomic CAS claim |
| `webhook` | `POST /hooks/{path}` |
| `subject` | `POST /events/{subject}` with dot-delimited `*` / `>` wildcard matching |
| `http` | Synchronous `/api/{path}` (`GET`/`POST`/`PUT`/`DELETE`/`PATCH`) with `Idempotency-Key` |
| `run_terminal` | Chains workflows on terminal status (`MAX_TRIGGER_DEPTH = 10` cycle guard) |
| `event` | Reactive wildcard matching (`budget.*`, `quota.exceeded`, `policy.deny`, `run.$status`) with recursion guard |

Trigger firings/failures and subject publishes emit redacted `trigger.fired`, `trigger.failed`, and `subject.published` rows directly into unified `events` (no separate history tables).

### Core Engine & Reliability Guarantees

- **15 DAG validation rules** enforced fail-fast via `dagblood.dag.validate` (including acyclicity via `graph.DiGraph.toposort()`, task/worker-group charsets, `skip_if`, retry bounds, `on_failure`/`compensate`, `state_graph` reachability, and typed step configs).
- **Immutable revisions**: canonical sorted-key BLAKE3 `def_hash` pinned per run (`workflow_def_revisions`).
- **Resilience & control**: `fixed`/`linear`/`exponential` retry backoff, `skip_if` dotpath conditions, `output_schema` validation, `on_failure` handlers, reverse-topological Saga `compensate`, `cancel_on` signals, `concurrency.max_runs`/`max_steps`, `max_task_concurrency`, `singleton` leases, global/keyed rate limits, and DLQ replay + soft-discard with undo.
- **Observability**: Prometheus `/metrics` (12 governance metrics + core telemetry), OpenAPI 3.1 (`/openapi.json` + `/docs`), SSE stream (`/events/stream`), `/health`, `/health/cluster`, `/health/telemetry`, `/ready`, and `ETag`/`If-None-Match` (`304 Not Modified`) on workspace, artifacts, and catalog.

### Mission Control Console (18 Views)

| Group | Views |
| --- | --- |
| **Monitor** | Dashboard · Runs (incl. Run Detail Debugger) · Logs · Metrics · Audit Log |
| **Operate** | Workflows · Triggers · Dead Letters · Workers |
| **Govern** | Authority · Secrets · Policies · Usage |
| **Configure** | Tools · Catalog · Concurrency · Storage · Config |

---

## Quickstart

### Build & Run

```sh
# Check, test, lint, and build native binary
blood check
blood test
bandage --fail-on warn
blood build dagblood_cli.main -o ./dagblood

# Run the zero-config in-memory showcase (all core step types + Saga + triggers)
./dagblood demo

# Start the single-process server (API + SQLite WAL + timer/cron tick + console)
./dagblood serve --addr 127.0.0.1:8080 --db ./dagblood.db
```

Open `http://127.0.0.1:8080/console/` for Mission Control, or `http://127.0.0.1:8080/docs` for OpenAPI 3.1.

### CLI Cheatsheet

CLI commands return real non-zero exit codes on errors, support `--json` (compact tables by default), honor `DAGBLOOD_SERVER`, and validate `--addr` / `DAGBLOOD_HTTP_ADDR` fail-fast (`1..=65535`).

```sh
# Diagnostics & status
./dagblood status
./dagblood doctor
./dagblood workers

# Workflows, runs & governance
./dagblood workflow register examples/code-review.json
./dagblood workflow list
./dagblood run start code-review-pipeline '{"pr":42}'
./dagblood run list
./dagblood run pause <run_id>
./dagblood run resume <run_id>
./dagblood run migrate <run_id> <def_hash>
./dagblood run revert <run_id> <revision>
./dagblood run fork <run_id> <revision> --json
./dagblood simulate-crash <run_id> <epoch> <nonce>   # dev/test only

# Triggers & dead letters
./dagblood trigger create code-review-pipeline --cron="*/5 * * * *"
./dagblood trigger test "0 * * * *" --tz=America/Sao_Paulo --count=3
./dagblood dlq list
./dagblood dlq replay 1

# Governance, discovery & storage
./dagblood authority list
./dagblood authority simulate <actor> <resource_type> <operation> <target>
./dagblood secret list
./dagblood policy list
./dagblood tool invoke <name> --version=1.0.0 '{"key":"value"}'
./dagblood usage --json
./dagblood catalog --json
./dagblood storage stats
./dagblood storage prune --keep-events=500
```

### Fluent `WorkflowBuilder` DSL (Blood)

```blood
let wf = dagblood.dag.WorkflowBuilder.new("release-pipeline", "1.0.0")
    .task("draft", "release.draft")
    .agent_loop("review", "release.review", 5, ["draft"])
    .wait_all_signals("checks", ["ci_green", "security_ok"], ["review"])
    .approval("gate", "Approve production release?", ["review"])
    .task_pinned("publish", "github.create_pr", "1.0.0", ["checks", "gate"])
    .build()?

let wf_json = wf.to_json()
```

---

## Embedding in Blood Applications

`dag.blood` supports two compiler-verified in-process embedding paths — both run inside your application binary with **no external daemon**.

### 1. Standalone Cyclic `StateGraph` (`calionauta/stategraph.blood`) — Ready via `.Git`

[`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) `v0.2.4` is a 3-member workspace (`pkg/stategraph`, `pkg/stategraph-sqlite`, `bench`). The pure Sans-I/O core (`pkg/stategraph`) declares **`deps: []`, `caps: []`** (zero clock, FS, random, or SQLite dependencies), and `pkg/stategraph-sqlite` supplies the optional WAL `SqliteStore`. `dag.blood` embeds the pure core directly over `dag.blood`'s single SQLite database without opening a second connection.

For the pure zero-cap core:

```blood
Dep {
    name: "stategraph"
    source: .Git { url: "https://github.com/calionauta/stategraph.blood.git", tag: "v0.2.4", path: "pkg/stategraph" }
    caps: []
}
```

Or add the optional SQLite adapter (`pkg/stategraph-sqlite`) with its transitive `bsqlite` grant:

```blood
Dep {
    name: "stategraph.sqlite"
    source: .Git { url: "https://github.com/calionauta/stategraph.blood.git", tag: "v0.2.4", path: "pkg/stategraph-sqlite" }
    caps: [.Clock, .Fs, .Random, .Stdio]
}
grants: [
    Grant { via: ["stategraph.sqlite", "bsqlite"], source: .Blood, caps: [.Clock, .Fs, .Random, .Stdio] }
]
```

```blood
let g = stategraph.Graph.new("review_turn")
    .node("draft", "Draft")
    .node("gate", "Review Gate", ["refine", "ship"])
    .edge(stategraph.START, "draft")
    .edge("draft", "gate")
    .branch("gate", "refine", "draft")
    .branch("gate", "ship", stategraph.END)
    .compile()?

provide { stategraph.sqlite.SqliteStore("./state.db") } {
    let outcome = stategraph.start<MyState>(g, "run-1", initial_state, handler, stategraph.RunOptions { max_steps: 20 })?
    // Supports pause_before + handler .Pause / resume (256-bit CAS token), continue_run, history, snapshot_at, revert, fork, inspect_lineage
}
```

### 2. Full `dagblood` Engine (`pkg/dagblood`) — Ready via `.Git`

You can run the full DAG engine, SQLite store, and embedded workers inside your own Blood binary — with **no HTTP server, no Datastar console, and no separate process** — by composing `dagblood.store`, `dagblood.engine`, `dagblood.testing`, and a custom `dagblood.worker.TaskHandler` layer (the same pattern used in [`cmd/dagblood/src/demo.blood`](cmd/dagblood/src/demo.blood) and [`examples/durable-ai-agent`](examples/durable-ai-agent/)).

`dag.blood` is structured as a 6-member workspace (`pkg/dagblood`, `pkg/dagblood-console`, `pkg/dagblood-http`, `cmd/dagblood`, `bench`, `examples/durable-ai-agent`) consuming standalone [`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) `v0.2.4` (`path: "pkg/stategraph"`, `caps: []`), [`calionauta/datastar.blood`](https://github.com/calionauta/datastar.blood) `v0.12.1` (`path: "pkg/datastar"`, `pkg/lint` in `test_deps`), [`calionauta/web.blood`](https://github.com/calionauta/web.blood) `v0.3.2`, [`calionauta/live.blood`](https://github.com/calionauta/live.blood) `v0.1.6`, and [`calionauta/aiconnect.blood`](https://github.com/calionauta/aiconnect.blood) `v0.8.0` via `.Git`. Add `dagblood` (plus `sql` / `sql.sqlite`) and the minimal transitive `grants` to your `package.blood` (or root `workspace.blood`):

```blood
Package {
    name: "my_app"
    version: "0.1.0"
    entry: "my_app.main"
    caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler, .Stdio]
    deps: [
        Dep {
            name: "dagblood"
            source: .Git { url: "https://github.com/calionauta/dag.blood.git", tag: "v0.7.6", path: "pkg/dagblood" }
            caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler, .Stdio]
        }
        Dep { name: "sql", source: .Blood, caps: [.Clock] }
        Dep { name: "sql.sqlite", source: .Blood, caps: [.Clock, .Fs, .Random, .Stdio] }
    ]
    grants: [
        Grant { via: ["dagblood", "http"], source: .Blood, caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
        Grant { via: ["dagblood", "http", "tls"], source: .Blood, caps: [.Fs] }
        Grant { via: ["dagblood", "http", "tls.io"], source: .Blood, caps: [.Fs, .Net] }
        Grant { via: ["dagblood", "schedule"], source: .Blood, caps: [.Clock] }
        Grant { via: ["sql.sqlite", "bsqlite"], source: .Blood, caps: [.Clock, .Fs, .Random, .Stdio] }
    ]
}
```

```blood
layer AppWorker: dagblood.worker.TaskHandler {
    fn handle(task_name: str, _ctx: dagblood.worker.TaskContext) -> dagblood.worker.TaskOutcome {
        .Complete { output_json: "{\"ok\":true,\"task\":${dagblood.json.quote(task_name)}}" }
    }
}

try {
    provide { sql.sqlite.Open("./app.db", sql.sqlite.OpenOptions { busy_ms: 5_000 }), AppWorker } {
        dagblood.store.configure_connection_pragmas(false)
        dagblood.store.migrate()?
        let t0 = dagblood.store.now_ms()
        let _ = dagblood.engine.register_workflow(wf_json, "app", t0)?
        let run = match dagblood.engine.start_run(dagblood.engine.StartRunRequest {
            workflow_name: "release-pipeline",
            input_json: "{}",
            actor: "app",
        }, t0)? {
            .Ok(r) => r
            .Err(e) => {
                std.sys.Stdio.eprintln("start err: ${e.message}")
                return 1u8
            }
        }
        let _ = dagblood.worker.drain_all(dagblood.worker.WorkerConfig { worker_id: "inproc-w" }, 20, t0, 50)?
        std.sys.Stdio.write_out("completed run=${run.id}\n")?
    }
} catch {
    _ => return 1u8
}
```

> **Note**: `pkg/dagblood` also works as a local workspace `.Path` member if you vendor the repository (`grants` live only in the root `workspace.blood`). No direct `stategraph`, `datastar`, or `live` dependency is required when importing `pkg/dagblood` via `.Git`.

### Upgrading Blood Toolchains & Lockfiles

This repository keeps a single root `package.lock` shared by its six workspace members (`pkg/dagblood`, `pkg/dagblood-console`, `pkg/dagblood-http`, `cmd/dagblood`, `bench`, `examples/durable-ai-agent`). Every `source: .Blood` dependency (including `bsqlite`) is pinned to `refs/tags/v<toolchain>` in the root `package.lock`.

If you change `toolchain` in `workspace.blood` and run `blood --frozen check` before refreshing `package.lock`, Blood rejects the stale tag pins because `--frozen` refuses to update the lockfile.

**Full workspace upgrade (inside a checkout of this repo):**

```sh
# 1. Update `toolchain` in workspace.blood to the target version
# 2. Refresh the root package.lock for all `source: .Blood` deps (without --frozen)
export BLOOD_TOOLCHAIN=local
blood pkg update

# 3. Preview and apply Blood's migration rewriter if needed
blood rewrite --to <new> --from <old>
blood rewrite --to <new> --from <old> --apply

# 4. Verify workspace under --frozen, benchmarks, and lint
blood --frozen check
blood test
blood bench
bandage --fail-on warn
./scripts/check-readme-surfaces.sh
```

Standalone cyclic graphs live in [`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) with its own `workspace.blood` and `package.lock`.

---

## For LLM Agents

### Recommended Runtime Discovery Order

1. `GET /v1/catalog` — lists tools (incl. MCP-imported), workflows, and sub-workflows with schemas and `ETag` / `304`.
2. `GET /openapi.json` — full OpenAPI 3.1 contract for every public HTTP route.
3. `POST /mcp` — JSON-RPC 2.0 adapter (`initialize`, `tools/list`, `tools/call`) enforcing operator auth and authority grants.
4. CLI with `--json` — scriptable, non-zero exit codes on failure, honors `DAGBLOOD_SERVER`.

### Repository Map

| Area | Files |
| --- | --- |
| Entrypoint & CLI | `cmd/dagblood/main.blood`, `cmd/dagblood/src/cli.blood`, `cmd/dagblood/src/demo.blood` |
| DAG model & validation | `pkg/dagblood/src/dag.blood`, `pkg/dagblood/src/dag_validate.blood`, `pkg/dagblood/src/duration.blood`, `pkg/dagblood/src/subject.blood` |
| Execution engine & triggers | `pkg/dagblood/src/engine.blood`, `pkg/dagblood/src/engine_advance.blood`, `pkg/dagblood/src/engine_timers.blood`, `pkg/dagblood/src/trigger.blood`, `pkg/dagblood/src/cron.blood`, `pkg/dagblood/src/wakeup.blood`, `pkg/dagblood/src/test_harness.blood` |
| SQLite store & schema | `pkg/dagblood/src/store.blood`, `pkg/dagblood/src/store_schema.blood`, `pkg/dagblood/src/errors.blood`, `pkg/dagblood/src/html_util.blood` |
| Worker SDK v2 | `pkg/dagblood/src/worker.blood` |
| Governance & AI runtime | `pkg/dagblood/src/{authority,secrets,tools,policy,effects,streams,snapshots,workspace,governance,sg_bridge,metering,catalog,mcp,futures}.blood` |
| Mission Control console (`dagblood.console`) | `pkg/dagblood-console/src/{console,console_assets,console_ds,console_telemetry,telemetry_dto,console_pages_dash,console_pages_run,console_pages_gov,console_pages_ops}.blood` |
| HTTP API, Push SSE & OpenAPI (`dagblood.http`) | `pkg/dagblood-http/src/{api,api_helpers,api_runs,api_gov,api_workers,openapi,sse_bus}.blood`, `pkg/dagblood/src/metrics_store.blood` |
| Benchmarks (`dagblood_bench`) | `bench/src/bench.blood` |
| Durable AI agent example (`durable_ai_agent`) | `examples/durable-ai-agent/src/{agent,agent_tests}.blood` |
| Standalone cyclic graphs | [`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) (`v0.2.4`, `path: "pkg/stategraph"`, `caps: []`) |
| Examples & verification | `examples/*.json`, `scripts/check-readme-surfaces.sh` |

### HTTP Status & Error Contract

| Status | Meaning |
| --- | --- |
| `400` | Malformed JSON/input, invalid protocol version (missing/`v1` on v2-only route), invalid/shell tool transport, bad cursor |
| `401` | Missing/invalid operator auth credentials or worker bearer token |
| `403` | Authority denial (`policy.deny`), missing `secret:reveal` card, path escape, `readonly` mutation, disabled `simulate-crash` |
| `404` | Workflow, run, tool, secret, revision, or artifact not found |
| `409` | Stale/missing claim fence, duplicate `(name, version)` conflict, pending policy approval, mid-step migration/revert refusal, failed artifact producer |
| `410` | Expired stream cursor (`after_seq < retained_min_seq`) |
| `413` | Per-run workspace quota exceeded |
| `422` | Validation failure (invalid DAG, unknown tool pin, widening derived authority card, negative workflow quotas) |
| `429` | Rate limit hit, budget force-stop, or run quota exceeded |
| `503` | Non-loopback console bind without auth configured |
| `504` | Bounded artifact wait timeout (`DAGBLOOD_ARTIFACT_WAIT_MS`) |

### Workflow JSON, Projections & NDJSON Exports

- **Strict RFC 8259 validation**: Workflow definitions, step configs, MCP server configs, JSON-RPC envelopes, trigger configs, middleware specs, and REST JSON object bodies reject duplicate object keys, non-finite numbers, leading zeros, unescaped control characters, unpaired surrogates, negative durations, non-string map values (`labels`, `metadata`, `respond.headers`), non-object roots on object endpoints, and unknown fields (HTTP `400` with `line`/`col` diagnostics). Floats are rejected on integer fields. Domain/range/graph rules, invalid `input_schema`/`output_schema` definitions, and unknown trigger kinds fail fast with HTTP `422`. Place custom annotations in `labels` (workflow) or `metadata` (step).
- **Schema enforcement scope**: Workflow `input_schema` is validated at `start_run` (HTTP `422` on mismatch) and `output_schema` at step completion. The lightweight validator enforces `type`, `required`, `properties`, `additionalProperties`, `enum`, and `items`; other JSON Schema keywords (e.g., `description`, `title`, `minimum`, `minLength`, `format`) are accepted as annotations without runtime enforcement.
- **Canonical storage & single-pass hashing**: Registered workflows are parsed once, validated directly from the AST (including dynamic `planner` steps, which emit `planner.rejected` on malformed JSON or validation errors), canonicalized (sorted object keys, normalized `-0.0` and whole safe floats), and persisted atomically inside an immediate SQLite transaction across `workflow_defs`, `workflow_def_revisions`, inline triggers, and `audit_log` so `blake3(def_json) == def_hash` always holds.
- **Compact agent projection**: Pass `?view=summary` to `GET /workflows/{name}` (or `--view=summary` to `dagblood workflow inspect`) for a minimal `{name, version, def_hash, step_count, steps}` graph without `workspace.initial_files`, `output_schema`, `metadata`, or `middleware`.
- **NDJSON / JSONL list export**: `GET /runs/{id}/events` (`?type=&step=&after_seq=&limit=`), `GET /runs/{id}/logs` (`?after_id=&limit=`), and `GET /dlq` accept `?format=json|ndjson|jsonl` (case-insensitive; explicit `?format=json` overrides `Accept: application/x-ndjson`) and CLI `--format=ndjson` (`run events`, `run logs`, `dlq list`). Events and logs are buffered per page with `limit` defaulting to `1000` (max `5000`).

---

## Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `DAGBLOOD_HTTP_ADDR` | `127.0.0.1:8080` | Bind address (validated fail-fast, port `1..=65535`) |
| `DAGBLOOD_DB` | `./dagblood.db` | SQLite file path (`serve` tightens DB and WAL/SHM sidecars to `0600`) |
| `DAGBLOOD_ENV` | `""` | Environment seeded into `app_settings` (empty makes `?env` placeholders fail closed) |
| `DAGBLOOD_SERVER` | `http://127.0.0.1:8080` | Remote server URL for CLI commands |
| `DAGBLOOD_CONSOLE_PASSWORD` | unset | Enables HTTP Basic Auth on non-loopback binds |
| `DAGBLOOD_CONSOLE_TRUST_FORWARDED_AUTH` | `false` | Trusts `X-Forwarded-User` on non-loopback binds when `true` |
| `DAGBLOOD_CONSOLE_READONLY` | `false` | Disables console POST mutations when `true` |
| `DAGBLOOD_DATA_DIR` | `<dirname(db_path)>/dagblood-data` | Blob and per-run workspace root (`./dagblood-data` for bare names / `:memory:`) |
| `DAGBLOOD_RETENTION_KEEP_EVENTS` | `500` | Terminal-run retention window `N` for `events` and `task_logs` |
| `DAGBLOOD_WORKSPACE_QUOTA_BYTES` | `67108864` | Default per-run workspace quota (64 MiB) |
| `DAGBLOOD_ARTIFACT_WAIT_MS` | `5000` | Bounded artifact wait timeout in milliseconds |
| `DAGBLOOD_ALLOW_SIMULATE_CRASH` | `false` | Dev/test-only gate for `simulate-crash` (`403` unless `true`) |
| `DAGBLOOD_MIDDLEWARE` | `[]` | Env-level policy middleware JSON array (validated fail-fast before listen) |
| `DAGBLOOD_MCP_SERVERS` | `[]` | Env-only HTTP MCP server import JSON array (validated fail-fast before listen) |

**Configuration precedence**: `CLI flags` -> `DAGBLOOD_* env in cmd/dagblood/main.blood` -> `workflow declarations` -> `tool/step pins` -> `run overrides` (effective quotas/capabilities take the stricter intersection/minimum where applicable).

## Worker Protocol v2 and Claim Fence

- **Version negotiation**: Workers send `protocol_version` on `POST /v1/workers/register` and `POST /v1/tasks/poll` (absent/empty = `v1`, `v2` explicit, unknown = `400`). v2-only routes reject absent/`v1` with a typed `4xx`.
- **Persisted write fence**: Every task claim and expired-lease reclaim increments `claim_epoch` and rotates `dispatch_nonce` on both `task_queue` and `step_states`. All `POST /v1/tasks/{id}/*` writes must carry both values (heartbeat also carries `queue_id` + `worker_id`; logs include `line`). Missing, empty, malformed, or stale values return `409` with zero side effects (unfenced `v1` logs return `409`).
- **Schema & auth**: `store_schema.migrate()` is idempotent and guarded (`PRAGMA table_info` / table checks, 20 hot-path indexes, no dropped rows). Worker routes remain open while zero active `worker_tokens` exist and enforce constant-time `Authorization: Bearer <token>` (`401`) once tokens exist. Console telemetry JSON/SSE strips `dispatch_nonce` and `approval_token`.
- **SDK & aliases**: `pkg/dagblood/src/worker.blood` defaults `WorkerConfig.protocol_version` to `"v2"`, adds `TaskContext.{heartbeat,record_effect,append_stream,report_usage}`, and exposes `poll_once_checked -> Result<bool, EngineError>` (keeping `poll_once` and `drain_all`). Unified aliases: `GET /v1/workflows`, `POST /v1/workflows`, `GET /v1/runs`, `POST /v1/runs`, and `GET /v1/workers`.

## Authority Kernel

Single capability authority kernel (`dagblood.authority`) covering step dispatch, `/v1/controlplane/*`, approval resolution, and resource operations.

- **Grant grammar**: `resource-type(owner) @ recipient : operation : target` — resource types `network`, `filesystem`, `tool`, `path`, and `secret` (trailing `*` prefix wildcards). Malformed syntax or unknown placeholders fail fast (`4xx`, zero persisted rows).
- **Placeholders**: `?agent`, `?workflow`, `?env` (from `DAGBLOOD_ENV`). Unset/empty `DAGBLOOD_ENV` or unresolved placeholders always fail closed.
- **Narrowing & revocation**: Derived cards (`parent_id`) may only narrow across all 5 components (widening = `422`). Revoking cascades to every descendant and records `authority_revocations` + `audit_log`.
- **Effective capabilities**: For non-reveal resource operations, effective capability is the intersection of workflow `grants`, step `grants`, worker `grants`, and active `authority_cards` (absent declarations default to unrestricted for those operations only).
- **Deny-by-default paths**: `secret.reveal` requires an explicit active `secret(...) @ ... : reveal : ...` card (`*` never matches/derives `reveal`; zero cards = `403`). Legacy `control-plane` aliases require explicit `required_capabilities`. Approvals route through the same kernel for authenticated operators. Every decision emits `policy.allow` or `policy.deny` into unified `events` (`audit_log` stays human-operator-only).

| Surface | Endpoints / Commands |
| --- | --- |
| Cards | `GET /v1/authority/cards` · `POST /v1/authority/cards` · `POST /v1/authority/cards/{id}/revoke` |
| Decisions & dry-run | `GET /v1/authority/decisions` · `POST /v1/authority/simulate` (`allowed`, `reason`, `matched_card_id`, `blocking_layer`, `suggested_grant`) |
| CLI & Console | `dagblood authority list|grant|revoke|simulate` · `/console/authority` |

## Opaque Secrets

Immutable, revision-pinned secrets (`dagblood.secrets`) keeping plaintext out of workflows, checkpoints, logs, events, telemetry, and console HTML.

- **Handle format**: `secret://<name>@<revision>` (`[a-zA-Z0-9._/-]`, no leading/trailing `/`, `//`, or `..`; monotonic `revision >= 1`), validated fail-fast via `parse_secret_ref`.
- **Storage & redaction**: Stored solely in the `0600` SQLite file (no app-layer encryption, no `DAGBLOOD_SECRET_KEY`). Generation-cached `RedactionIndex` (raw, JSON-escaped, HTML-escaped, longest-first) replaces stored secret values with `[REDACTED]` at persistence and non-reveal egress boundaries.
- **Gated reveal**: Sole plaintext egress is `POST /v1/secrets/{name}/reveal`, authorized via `dagblood.authority` (`secret:reveal`, zero cards = `403`, invalid revision = `400`, missing = `404`), emitting metadata-only `secret.revealed` events.

| Surface | Endpoints / Commands |
| --- | --- |
| Metadata & rotate | `GET /v1/secrets` · `GET /v1/secrets/{name}` · `POST /v1/secrets` · `POST /v1/secrets/{name}/revisions` |
| Reveal | `POST /v1/secrets/{name}/reveal` |
| CLI & Console | `dagblood secret list|create|rotate` · `/console/secrets` |

## Tool Registry

Versioned, immutable tool registry (`dagblood.tools`, BLAKE3 `revision_hash`) with a single host-side `invoke_tool` entrypoint.

- **Immutable versions & transports**: Re-registering `(name, version)` with a different payload returns `409 Conflict`. Only `http`, `mcp` (JSON-RPC 2.0 `tools/call`), and `worker_group` (`202` async enqueue) are accepted; shell/exec transports (`shell`, `exec`, `bash`, `sh`, `cmd`, `powershell`, `subprocess`, `command`, `cli`) fail fast with `400`.
- **Step pins**: Optional `tool: { "name": "...", "version": "..." }` on `StepDef`; unknown pins fail fast at registration (`422`) and dispatch.
- **`invoke_tool` pipeline**: `1.` Authority gate (`tool:invoke`, `403` before secret resolution) -> `2.` Middleware seam -> `3.` Secret resolution (`secret://<name>@<rev>`) -> `4.` Effect journal seam -> `5.` Transport execution -> `6.` Metering seam -> `7.` Redacted `tool.invoked` event.

| Surface | Endpoints / Commands |
| --- | --- |
| Registry & invoke | `POST /v1/tools` · `GET /v1/tools` · `GET /v1/tools/{name}` · `GET /v1/tools/{name}/versions/{version}` · `POST /v1/tools/{name}/invoke` |
| CLI & Console | `dagblood tool invoke <name> [--version=<v>] [args-json]` · `/console/tools` |

## Policy Middleware & Shared Metering

Host-enforced declarative middleware (`pkg/dagblood/src/policy.blood`, `pkg/dagblood/src/metering.blood`) evaluated strictly in order **`env -> workflow -> tool`** on both task dispatch and `invoke_tool`:

- **Sources**: `env` (`DAGBLOOD_MIDDLEWARE`, validated before listen), `workflow` (`WorkflowDef.middleware`, validated in `dagblood.dag.validate`), and `tool` (`tools_revisions.middleware`, `400` on invalid).
- **Built-ins** (`[{ "name", "config", "secret_scopes" }]`):
  - `approval` — inserts `policy_approvals` row with 256-bit single-use CAS token (never exposed) and blocks with `409 approval_pending`.
  - `redaction` — scrubs stored secret plaintext via `dagblood.store.redact_text`.
  - `rate_limit` — sliding-window limit over `rate_limit_hits` (`429 rate_limited`).
  - `path_policy` — `validate_path_containment` (shared with workspaces), rejecting `..`, escapes, null bytes, and backslashes.
  - `budget` — enforces `max_tokens`, `max_cost`, `max_bytes`, `max_calls` via shared `usage_ledger` (`429 budget_exceeded`).
- **Secret scopes & replay**: Declared `secret_scopes` enforce via `dagblood.authority.enforce`. Decisions keyed by `(run_id, step_id, iteration, seq, stage, middleware)` persist in `policy_replay_decisions` so replays avoid re-consuming tokens or rate-limit hits.

| Surface | Endpoints / Commands |
| --- | --- |
| Policies & approvals | `GET /v1/policies` · `GET /v1/policies/decisions` · `POST /v1/policies/approvals/{id}/resolve` |
| CLI & Console | `dagblood policy list|decisions|approve` · `/console/policies` |

## Effect Journal

First-write-wins record-or-replay (`pkg/dagblood/src/effects.blood`) backed by `step_effects` (`PRIMARY KEY (run_id, step_id, iteration, seq, effect_key)`) with host-allocated `seq` and automatic secret redaction.

- **Surfaces**:
  1. **Worker effects** — `POST /v1/tasks/{id}/effects/{effect_key}` (`v2`-only, `400` on absent/`v1`; claim-fenced, `409` on stale).
  2. **Host HTTP/MCP tool transport** — checked before secret resolution and `http.Client`; cache hits emit `effect.replayed` with zero outbound call.
  3. **`agent_loop` model dispatch** — same `v2` fenced route with `effect_key = "model"`, `surface = "model"`, supporting worker outcomes or host-side HTTP `dispatch`.
- **Error classification**: `"transient"` (timeouts, network errors, `5xx`, `408`, `429`, lease loss) retries strictly within the current iteration up to `max_retries` (default `3`). `"permanent"` (auth/validation, other `4xx`, `permanent: true`) stops immediately. Emits `effect.recorded`, `effect.replayed`, and `effect.failed` into unified `events`.
- **API & Console**: `GET /runs/{id}/effects` (`404` if missing) · Run Detail **Effects** tab · `/console/storage`.
- **Caveat**: Prevents duplicate replays *after* local SQLite commit; external mutating endpoints still need peer idempotency keys in case of a crash mid-flight.

## Durable Streams

Resumable per-run streams (`pkg/dagblood/src/streams.blood`) directly over unified `events` (`seq AUTOINCREMENT`) — no separate stream or audit table.

- **Catch-up**: `GET /runs/{id}/stream` (cursor: `?after_seq=<N>` -> `Last-Event-ID` -> `0`; invalid/negative = `400`). Supports JSON (default) and one-shot SSE (`Accept: text/event-stream` or `?format=sse`).
- **Idempotent append (`stream_idempotency`)**: Duplicate `(run_id, idempotency_key)` returns `200` (`duplicate: true`, original `seq`); new append returns `201`.
  - Operator: `POST /runs/{id}/stream/append` (console auth required; `readonly` = `403`).
  - Worker: `POST /v1/tasks/{id}/stream/append` (`v2`-only + claim fence; `409` on stale).
- **Retention expiry & lineage**: When `retained_min_seq > 0` and `after_seq < retained_min_seq`, emits `stream.cursor_expired` and returns `410 Gone`. Forked runs expose `parent_run_id` / `parent_seq` in JSON, `X-Dagblood-Parent-Run` / `X-Dagblood-Parent-Seq` headers, and SSE comments without mixing parent rows. Recursive scrubbing strips `dispatch_nonce`, `approval_token`, `token`, `nonce`, `secret`, and `password`.
- **Console**: Run Detail **Stream** tab (`data-stream-resume-seq`, live tail) · `/console/storage`.

## Snapshots, Content-Addressed Blobs & Retention

BLAKE3 content-addressed blobs, multipart checkpoints, side-effect-free restore, and SQLite-only terminal-run pruning (`pkg/dagblood/src/snapshots.blood`).

- **Blobs (`blobs`)**: Stored at `<data_dir>/blobs/<first2>/<hash>` with POSIX mode `0600` via atomic temp + rename, deduplicated by BLAKE3 hash, verified against symlinks and hash integrity on read.
- **Checkpoints (`run_snapshots`, `snapshot_blob_refs`)**: `save_multipart_checkpoint` redacts `state_json`, persists named `0600` blob parts, increments revision, and emits `snapshot.saved`. `restore_run_from_snapshot` restores state without re-running initialization side effects (`snapshot.restored`).
- **Retention & prune**: Triggers on terminal runs only (`completed`, `failed`, `cancelled`, `timed_out`), saves a `terminal` snapshot first, keeps the last `N` `events` and `task_logs`, cleans completed `task_queue` rows, fired `timers`, and consumed `agent_inputs`, advances `runs.retained_min_seq`, increments `app_settings("retention_pruned_events_total")`, and **never deletes `audit_log` or `step_states`**.

| Surface | Endpoints / Commands |
| --- | --- |
| Snapshots & blobs | `GET /runs/{id}/snapshots` · `GET /v1/storage/blobs` · `POST /v1/storage/prune` (operator auth, refcount-aware orphan blob GC) |
| CLI & Console | `dagblood storage stats|prune` · `/console/storage` (38 tables + blob/retention KPIs) |

## Per-Run Workspace & Artifacts

Isolated per-run workspaces (`pkg/dagblood/src/run_workspace.blood`) under `<data_dir>/workspaces/<run_id>` with seed validation, quotas, OS-level symlink containment, and bounded artifact serving.

- **Quotas & seeds**: Optional `WorkflowDef.workspace` (`quota_bytes`, `initial_files`), validated fail-fast (`dag_validate`). Precedence: `runs.workspace_quota_bytes` > workflow `workspace.quota_bytes` > `DAGBLOOD_WORKSPACE_QUOTA_BYTES` (`67108864`). Over-quota writes emit `workspace.quota_rejected` and return `413` with zero mutation.
- **Containment & recovery**: Reuses `dagblood.policy.validate_path_containment` plus segment-by-segment `lstat` (rejects symlinks with `403`), `resolve` containment check, and `read_regular_bounded_nofollow`. Writes are atomic `0600` + BLAKE3 blobs + `workspace` multipart snapshot (`restore_run_workspace`).
- **Bounded artifact wait**: `GET /runs/{id}/artifacts/*path` waits up to `DAGBLOOD_ARTIFACT_WAIT_MS` for the producer step (`200` committed, `409 artifact_producer_failed`, `504 artifact_wait_timeout`, `404` missing; supports `ETag` / `304`, never serves partial bytes).

| Surface | Endpoints |
| --- | --- |
| Worker (`v2` fenced) | `PUT /v1/tasks/{id}/workspace/*path` · `GET /v1/tasks/{id}/workspace/*path` |
| Run & artifacts | `GET /runs/{id}/workspace` · `GET /runs/{id}/workspace/*path` · `GET /runs/{id}/artifacts/*path` |
| Console | Run Detail **Workspace / Artifacts** tab · `/console/storage` |

## Run Governance

Five operator-authenticated lifecycle primitives (`pkg/dagblood/src/governance.blood`, `pkg/dagblood/src/sg_bridge.blood`) built on [`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) over the unified SQLite database (`readonly` = `403`, unauth = `401`/`503`).

| Action | Route | CLI | Behavior |
| --- | --- | --- | --- |
| **Boundary Migration** | `POST /runs/{id}/migrate` | `dagblood run migrate <id> <def_hash>` | Migrates non-terminal run at a clean step boundary (`409` mid-step / workflow mismatch / incompatible state), adds new steps, tightens quotas |
| **Pause** | `POST /runs/{id}/pause` | `dagblood run pause <id>` | Persists `runs.paused = 1`; defers dispatch, loop re-dispatch, and timers while allowing in-flight completions |
| **Resume** | `POST /runs/{id}/resume` | `dagblood run resume <id>` | Clears `runs.paused = 0` and restarts `advance_run` |
| **Non-Destructive Revert** | `POST /runs/{id}/revert` | `dagblood run revert <id> <revision>` | Appends a new head revision referencing target state (preserves all history & events), restores workspace snapshot (`409` mid-step) |
| **Time-Travel Fork** | `POST /runs/{id}/fork` | `dagblood run fork <id> <revision>` | Creates child run (`201`) with `parent_run_id` / `parent_seq`, copied `step_effects`, and zero-copy shared `workspace_files` |
| **Simulate Crash** *(dev/test only)* | `POST /runs/{id}/simulate-crash` | `dagblood simulate-crash <id> <epoch> <nonce>` | Disabled (`403`) unless `DAGBLOOD_ALLOW_SIMULATE_CRASH=true`; validates claim fence, reclaims lease, rotates epoch/nonce (never echoes raw nonce) |

Console: Run Detail **Governance** tab (paused badge, `def_hash`, lineage table with row-level `Revert`/`Fork`, Migrate `<select>` + `<datalist>`, Pause/Resume, collapsed Simulate Crash danger accordion).

## Metering & Quotas

Shared `usage_ledger` accounting (`pkg/dagblood/src/metering.blood`) with attributed rollups, quotas, and `agent_loop` budget thresholds — no duplicate counters or extra audit table.

- **Fuel**: Cumulative `agent_loop` iterations (`step_states.iteration`) plus host model/tool calls (`usage_ledger.calls`) — never CPU or VM instructions.
- **Attribution**: Host tools (`tool:<name>@<version>`), non-replayed model effects (`effect:model`), and worker reports (`worker`).
- **Quotas & budgets**: Optional `WorkflowDef.quotas` (`tokens`, `cost`, `calls`, `bytes`; `0` = unlimited) narrowed via `min()` with run-start overrides on `POST /runs`. `agent_loop` supports `budget_warn_at` (emits `budget.warn` once) and `budget_force_at` (`429 budget_force_stopped`). Exceeding run quota emits `quota.exceeded` and returns `429 quota_exceeded`.

| Surface | Endpoints / Commands |
| --- | --- |
| Report & query | `POST /v1/tasks/{id}/usage` (`v2` fenced) · `GET /usage` (`?run_id=`, `?workflow=`, `?step_id=`) |
| CLI & Console | `dagblood usage --json` · `/console/usage` |

## Discovery Catalog & MCP Adapters

SQLite-backed runtime discovery (`pkg/dagblood/src/catalog.blood`) and env-only HTTP MCP import/export (`pkg/dagblood/src/mcp.blood`).

- **Env-only MCP import (`DAGBLOOD_MCP_SERVERS`)**: Validated fail-fast in `cmd/dagblood/main.blood` via `std.url.parse` before listen (HTTP/HTTPS only; rejects `command`/`cmd`/`args`/`stdio`/invalid middleware). Projects tools as immutable `<server>.<tool>` (`transport_kind = "mcp"`) executed through official `mcp.http.Client` inside `dagblood.tools.invoke_tool` (optional `commands.protocol_mode`: `auto` / `modern` / `legacy`).
- **Catalog & task injection**: `GET /v1/catalog` (`ETag` / `304`) lists tools, workflows, and sub-workflows; `enqueue_task_step` injects compact redacted catalog JSON into `TaskContext.catalog_json`. `POST /v1/catalog/invoke` dispatches tools via `invoke_tool` and workflows via `authority.enforce` + `engine.start_run`.
- **MCP export (`POST /mcp`)**: Dual-era **JSON-RPC 2.0** adapter built on official `pkg/mcp` and `pkg/mcp/http` (`2026-07-28` stateless `server/discover` + `2025-11-25` handshake, plus primed stateless `mcp.Session` compatibility for bare callers). Enforces console auth (`std.Redacted<str>` Basic password) and `authority.enforce` (denied = `-32003` + `policy.deny`; unknown tool = `-32602`). Exposes `workflows.list`, `workflows.start`, `runs.list`, `runs.get`, `approvals.resolve`, and catalog tools with `readOnlyHint`/`destructiveHint` annotations and `structuredContent` results. Emits redacted `mcp.call` events and operator `audit_log` rows on mutations.
- **CLI & Console**: `dagblood catalog --json` · `/console/catalog`. Human-readable CLI summaries and `eprintln` diagnostics escape terminal hazards with `std.text.escape_term_hazards`; `cmd/dagblood` links AWS-LC TLS (`tls.awslc.Sys` + `tls.awslc.Live`); `dagblood.store.export_db_bytes()` wraps `sql.sqlite.Sqlite.export_bytes()` for in-memory snapshot round-trips via `sql.sqlite.OpenBytes`.

## Durable Futures

Extends `wait_for_event` (`signals: Vec<str>`) and `sub_workflow` (`workflows: Vec<str>`) with durable `wait_all` and `wait_any` semantics backed by `step_futures` (`pkg/dagblood/src/futures.blood`).

- **Backward compatible**: Single-target `signal` / `workflow` fields stay unchanged; setting both/neither, blanks, duplicates, or unknown `wait_mode` fails fast (`422`).
- **Semantics**: `wait_all` completes once every future resolves (survives restarts and early arrivals). `wait_any` completes the parent step exactly once on the first winner without cancelling siblings (late arrivals still record `future.resolved`). Timeouts and cancellations emit `future.timed_out` / `future.cancelled`.
- **API & Console**: `GET /runs/{id}/futures` · Run Detail **Futures** tab (1-click inline **Send Signal** buttons) · `/console/storage`.

## Prometheus Governance Metrics

`GET /metrics` exports 12 SQLite-derived governance metrics alongside core workflow/run/queue metrics:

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

- **Secrets & blobs at rest**: Local SQLite DB, sidecars, blobs, and workspace files rely on POSIX `0600` permissions only — no app-layer encryption, no `DAGBLOOD_SECRET_KEY`, no automatic background GC timer, and no cross-node object-store replication (orphan blobs are reclaimed via `POST /v1/storage/prune`).
- **Effect journal remote-write caveat**: Prevents duplicate replays *after* local SQLite commit; if a crash occurs *after* an external API accepts a write and *before* persistence, external endpoints still require peer idempotency keys.
- **Fuel accounting**: `fuel` counts agent-loop iterations (`step_states.iteration`) plus host model/tool calls (`usage_ledger.calls`), not CPU time or VM instructions.
- **Runtime defaults**: `DAGBLOOD_ARTIFACT_WAIT_MS=5000`, `DAGBLOOD_RETENTION_KEEP_EVENTS=500`, `DAGBLOOD_WORKSPACE_QUOTA_BYTES=67108864` (64 MiB), `DAGBLOOD_DATA_DIR=<dirname(db_path)>/dagblood-data`.
- **MCP transport boundary**: HTTP/HTTPS JSON-RPC 2.0 only — no host shell, `stdio`, or `exec` transports.

---

## Origins & Inspirations

<sub>`dag.blood` originally began as an experiment inspired by [`danmestas/dagnats`](https://github.com/danmestas/dagnats) — reimagining durable DAG orchestration over pure-Blood SQLite instead of a NATS/JetStream cluster — and evolved into its own durable workflow engine and AI agent governance runtime drawing further architectural inspiration from:</sub>

- <sub>**[Golem](https://github.com/golemcloud/golem)** — capability authority cards (`resource-type(owner) @ recipient : operation : target`), opaque secrets, versioned tool security and middleware chains, idempotent effect journaling, durable streams, snapshots and per-run workspaces, run lifecycle governance (pause, revert, fork, boundary migration, crash-recovery simulation), fuel/quota metering, durable futures, and MCP integration.</sub>
- <sub>**[LangGraph](https://github.com/langchain-ai/langgraph)** — the cyclic, checkpointed `StateGraph` execution model with human-in-the-loop pause/resume, time-travel inspection, and non-destructive state forking ([`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood)).</sub>
