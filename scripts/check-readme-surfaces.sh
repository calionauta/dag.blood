#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

README="README.md"
API="pkg/dagblood-http/src/api.blood"
CLI="cmd/dagblood/src/cli.blood"
MAIN="cmd/dagblood/main.blood"
METRICS="pkg/dagblood/src/metrics_store.blood"

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

norm_route() {
    printf '%s' "$1" \
        | sed -E 's/\?.*$//' \
        | sed -E 's#\*([a-zA-Z0-9_]+)#{\1}#g' \
        | sed -E 's#\{[^}]+\}#{}#g'
}

# 0. Verify README Blood version matches workspace.blood toolchain
TOOLCHAIN="$(sed -n 's/^[[:space:]]*toolchain:[[:space:]]*"\([^"]\+\)".*/\1/p' workspace.blood)"
[ -n "$TOOLCHAIN" ] || fail "missing toolchain in workspace.blood"
grep -Fq "\`Blood ${TOOLCHAIN}\`" "$README" || fail "README missing \`Blood ${TOOLCHAIN}\` badge"
grep -Fq "**Blood \`${TOOLCHAIN}\`**" "$README" || fail "README missing **Blood \`${TOOLCHAIN}\`** tech stack entry"
grep -Fq "Blood \`${TOOLCHAIN}\`" "$README" || fail "README missing Blood \`${TOOLCHAIN}\` reference"
stale_versions="$(grep -oE 'Blood `?0\.0\.[0-9]+`?' "$README" | grep -Fv "$TOOLCHAIN" || true)"
[ -z "$stale_versions" ] || fail "README contains stale Blood version(s) differing from workspace.blood ($TOOLCHAIN): $(printf '%s' "$stale_versions" | tr '\n' ' ')"

# 1. Verify expected governance README headings
expected_headings=(
    "## Environment Variables"
    "## Worker Protocol v2 and Claim Fence"
    "## Authority Kernel"
    "## Opaque Secrets"
    "## Tool Registry"
    "## Policy Middleware & Shared Metering"
    "## Effect Journal"
    "## Durable Streams"
    "## Snapshots, Content-Addressed Blobs & Retention"
    "## Per-Run Workspace & Artifacts"
    "## Run Governance"
    "## Metering & Quotas"
    "## Discovery Catalog & MCP Adapters"
    "## Durable Futures"
    "## Prometheus Governance Metrics"
    "## Honest Limits"
)
for h in "${expected_headings[@]}"; do
    grep -Fq "$h" "$README" || fail "missing README heading: $h"
done

# 2. Verify honest limits, defaults, and precedence markers
for marker in \
    "Configuration precedence" \
    "0600" \
    "DAGBLOOD_SECRET_KEY" \
    "peer idempotency" \
    "DAGBLOOD_ARTIFACT_WAIT_MS=5000" \
    "DAGBLOOD_RETENTION_KEEP_EVENTS=500" \
    "DAGBLOOD_WORKSPACE_QUOTA_BYTES=67108864" \
    "dagblood-data" \
    "JSON-RPC 2.0" \
    "fuel"; do
    grep -Fq "$marker" "$README" || fail "missing honest-limits/config marker in README: $marker"
done

# Extract governance slice of README (from "## Worker Protocol v2" to EOF) + "## Environment Variables"
GOV_TMP="$(mktemp)"
API_ROUTES_TMP="$(mktemp)"
trap 'rm -f "$GOV_TMP" "$API_ROUTES_TMP"' EXIT

awk '/^## Environment Variables/,/^## Worker Protocol v2/' "$README" > "$GOV_TMP"
awk '/^## Worker Protocol v2/,0' "$README" >> "$GOV_TMP"

# Build normalized list of METHOD PATH pairs from b.add(...) in src/api.blood
grep -oE 'b\.add\(\.[A-Za-z]+, "[^"]+"' "$API" | while IFS= read -r line; do
    method="$(printf '%s' "$line" | sed -E 's/b\.add\(\.([A-Za-z]+),.*/\1/' | tr '[:lower:]' '[:upper:]')"
    raw_path="$(printf '%s' "$line" | sed -E 's/.*"([^"]+)"$/\1/')"
    printf '%s %s\n' "$method" "$(norm_route "$raw_path")"
done | sort -u > "$API_ROUTES_TMP"

# 3. Verify every backticked governance route (GET|POST|PUT|DELETE|PATCH /...) matches src/api.blood
checked_routes=0
while IFS= read -r tok; do
    [ -z "$tok" ] && continue
    method="$(printf '%s' "$tok" | awk '{print $1}')"
    raw_path="$(printf '%s' "$tok" | awk '{print $2}')"
    # Skip wildcard prose patterns like /v1/tasks/{id}/* or /v1/controlplane/*
    case "$raw_path" in
        */\*|*"|"*|"/console/"*) continue ;;
    esac
    norm_p="$(norm_route "$raw_path")"
    # Exact method + normalized path match, or wildcard fallback (/v1/secrets/{path})
    if grep -Fxq "$method $norm_p" "$API_ROUTES_TMP"; then
        checked_routes=$((checked_routes + 1))
    elif [ "$norm_p" = "/v1/secrets/{}" ] || [ "$norm_p" = "/v1/secrets/{}/revisions" ] || [ "$norm_p" = "/v1/secrets/{}/reveal" ]; then
        grep -Fxq "$method /v1/secrets/{}" "$API_ROUTES_TMP" || fail "README route missing in $API: $tok"
        checked_routes=$((checked_routes + 1))
    else
        fail "README governance route not found in $API: $tok (normalized: $method $norm_p)"
    fi
done < <(grep -oE '`(GET|POST|PUT|DELETE|PATCH) /[^`]+`' "$GOV_TMP" | tr -d '`' | sort -u)

[ "$checked_routes" -gt 0 ] || fail "no governance routes checked from README"

# 4. Verify CLI governance commands exist in src/cli.blood / main.blood
cli_cmds=(
    "tool invoke"
    "run migrate"
    "run pause"
    "run resume"
    "run revert"
    "run fork"
    "simulate-crash"
    "doctor"
    "authority list"
    "authority simulate"
    "secret list"
    "policy list"
    "usage"
    "catalog"
    "workers"
    "storage stats"
    "storage prune"
)
for cmd in "${cli_cmds[@]}"; do
    grep -Fq "$cmd" "$README" || fail "CLI command missing in README: $cmd"
    case "$cmd" in
        "tool invoke")
            grep -Fq '"tool"' "$CLI" && grep -Fq '"invoke"' "$CLI" && grep -Fq 'run_tool_invoke' "$MAIN" \
                || fail "CLI command missing in source: $cmd" ;;
        "run migrate")
            grep -Fq '("run", "migrate")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "run pause")
            grep -Fq '("run", "pause")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "run resume")
            grep -Fq '("run", "resume")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "run revert")
            (grep -Fq '("run", "revert")' "$CLI" || grep -Fq '"revert" if pos.len() > 3' "$CLI") \
                || fail "CLI command missing in $CLI: $cmd" ;;
        "run fork")
            grep -Fq '"fork" if pos.len() > 3' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "simulate-crash")
            grep -Fq '("simulate-crash"' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "doctor")
            grep -Fq '"doctor" => run_doctor_cli' "$MAIN" && grep -Fq 'pub fn run_doctor' "$CLI" \
                || fail "CLI command missing in source: $cmd" ;;
        "authority list")
            grep -Fq '("authority", "list")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "authority simulate")
            grep -Fq '("authority", "simulate")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "secret list")
            grep -Fq '("secret", "list")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "policy list")
            grep -Fq '("policy", "list")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "usage")
            grep -Fq '("usage", _)' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "catalog")
            grep -Fq '("catalog", _)' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "workers")
            grep -Fq '("workers", _)' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "storage stats")
            grep -Fq '("storage", "stats")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
        "storage prune")
            grep -Fq '("storage", "prune")' "$CLI" || fail "CLI command missing in $CLI: $cmd" ;;
    esac
done

# 5. Verify every DAGBLOOD_* env var in governance README sections exists in main.blood
# (Explicitly exclude DAGBLOOD_SECRET_KEY which README documents as NOT implemented.)
checked_envs=0
while IFS= read -r var; do
    [ -z "$var" ] && continue
    [ "$var" = "DAGBLOOD_SECRET_KEY" ] && continue
    grep -Fq "$var" "$MAIN" || fail "README env var missing in $MAIN: $var"
    checked_envs=$((checked_envs + 1))
done < <(grep -oE 'DAGBLOOD_[A-Z0-9_]+' "$GOV_TMP" | sort -u)

[ "$checked_envs" -gt 0 ] || fail "no DAGBLOOD_* env vars checked from README"

# 6. Verify all 12 governance Prometheus metric names exist in both README and src/metrics_store.blood
metrics_list=(
    dagblood_policy_decisions_total
    dagblood_tool_invocations_total
    dagblood_secret_reveals_total
    dagblood_effect_replays_total
    dagblood_stream_expired_total
    dagblood_blobs_total
    dagblood_retention_pruned_events_total
    dagblood_workspace_quota_rejections_total
    dagblood_governance_actions_total
    dagblood_usage_total
    dagblood_mcp_calls_total
    dagblood_futures_total
)
for m in "${metrics_list[@]}"; do
    grep -Fq "$m" "$README" || fail "metric missing in README: $m"
    grep -Fq "$m" "$METRICS" || fail "metric missing in $METRICS: $m"
done

echo "ok: README governance surfaces verified (routes=$checked_routes, envs=$checked_envs, cli=${#cli_cmds[@]}, metrics=${#metrics_list[@]})"
