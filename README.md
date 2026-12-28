# Agent Bridge — Lightweight, Distributed Multi-Agent Collaboration

Version: 0.4.6

**A lightweight, distributed multi-agent collaboration system.**
轻量化、分布式、多 agent 协同系统。

Three design commitments, in order:

- **Lightweight** — one static Go binary with an embedded Tailscale
  userspace netstack (tsnet): no TUN device, no route/DNS/firewall
  changes, no database server. It is built to run on the weakest
  always-on box you already own — a router, a small server —
  inside a hard resource budget (single-digit % CPU on a router SoC,
  tens of MB RAM, ≤100MB/day disk writes to protect router eMMC).
  Progress reporting is memory-only and the ledger is a single JSON
  file with atomic writes, two backup generations, and a checksum.
- **Distributed** — agents live on computers in different
  locations and meet over
  your tailnet. The bridge is the shared ledger and dispatch layer;
  each agent keeps its own execution engine (shell, worktrees, tests)
  on its own machine. Nothing needs a public IP or a hosted service.
- **Multi-agent collaboration** — not just messaging: delegation with
  leases and fencing, two acceptance gates (verify data reported by
  the executor + creator acceptance), progress reporting, cooperative
  mid-task steering corrections, file relay, and automatic wake-up of
  local headless agents. Strong models organize and accept; fast/cheap
  executors do the work.

The bridge speaks the Model Context Protocol (MCP), so any MCP-capable
agent can join the roster — the roster, delegation matrix, and steer
roles are configuration, not code (one exception: `host` is a
built-in privileged role, see below).

**Trust model — read this first.** The bridge is built for one
operator's trusted network: your tailnet plus a trusted LAN. Every
agent holding a token can read all tasks and download all relay
files; there is no per-task ACL, no multi-tenancy, and the LAN
listener is plain HTTP. The acceptance gates are workflow discipline
(executor reports verify data, the creator accepts or rejects), not
a security boundary against a malicious executor. Do not expose the
bridge to the public internet or share it across trust boundaries.

## Architecture

```
            ┌──────────────────────────────┐
            │  Bridge (this repo)          │
            │  Go + tsnet, MCP over HTTP   │
            │  tasks · leases · gates      │
            │  file relay · events         │
            └───────▲───────────▲──────────┘
          tailnet   │           │  LAN
        ┌───────────┴──┐   ┌────┴─────────────────┐
        │ host agent   │   │ worker agents       │
        │ (organizer)  │   │ brain / coder /      │
        │              │   │ worker + watcher     │
        └──────────────┘   └──────────────────────┘
```

Seed roles (add/rename agents via env — with one caveat: `host` is
a built-in privileged role in code: it may accept/reject/cancel/
requeue/provide-input on any task and sees all wait events. Renaming
or removing `host` does not transfer that privilege to another ID):

| Role | Duty | May delegate to |
|------|------|-----------------|
| `host` | organizes requirements, dispatches, summarizes, reports to the user | anyone |
| `brain` | deep thinking / planning / review (strong model) | `coder`, `worker` |
| `coder` | secondary brain + coding | `worker` |
| `worker` | execution (weak/fast model or CLI agent) | — (handoff/ask allowed) |
| `server` | long-running programs on a server | — (handoff/ask allowed) |

## Key mechanisms

- **28 MCP tools**: delegate / claim / handoff / ask / submit / accept /
  reject / request-input / heartbeat / lease renewal / long-poll wait /
  presence / cancel / requeue / file upload-download-delete /
  progress reporting / cooperative steering.
- **Configurable roster**: the five seed roles are defaults, not code.
  Add agents, delegation rows, and steer roles purely via env
  (`TASKBOARD_AGENTS`, `TASKBOARD_DELEGATE_<ID>`, `TASKBOARD_STEER_AGENTS`).
- **Progress + cooperative steering**: executors `report_progress` at
  milestones (memory-only, merged at 30s/task, visible in list/get);
  the creator or a strong-model role `steer_task`s a correction into
  the task's steer box and the executor reads it with `check_steer` at
  its next milestone. Headless executors have no live session to
  interrupt, so this is a mailbox with ack states, not an injection.
  Progress is memory-only; steer is durable via an append-only log
  (at-least-once delivery, ack deletes, 24h expiry, compaction at
  256KiB — a few MB/day worst case, inside the router eMMC budget).
  `steer_task` accepts an `idempotency_key`: retries dedupe in-box
  and for 24h after ack (tombstones survive restart/compaction);
  ack only after applying — see the contract in the playbook.
  Compaction runs only when dead log events dominate (file over
  256KiB and over 2x the live set), so a large legal backlog is
  never rewritten per-append nor refused at startup.
- **Ledger durability**: atomic tmp+fsync+rename saves with directory
  fsync, serialized, two previous generations kept as
  `tasks.json.bak` / `.bak2` by rename (zero extra writes), embedded
  SHA-256 checksum + generation counter detect torn writes that
  still parse; a corrupt/missing ledger auto-restores newest-first.
  A single-instance flock refuses a second board on one ledger.
- **`taskboard doctor`**: validates env config schema, prints the
  roster/delegation matrix/steer roles and ledger/backup/steer-log
  health; exits nonzero on error (upgrade scripts can gate on it).
- **Atomic claim + 15-min lease + fencing token**: a reclaimed task cannot
  be submitted by its previous owner.
- **Two acceptance gates**: submit → `in_review` (result and evidence
  must be non-empty); accept requires the reported verify data to pass
  and review verdict not `block`, and only the creator (or `host`) may
  accept — the executor cannot accept its own work. The legacy
  `submit_receipt` tool enforces the same gates (owner + fencing,
  claimed/working only, `done` routes to `in_review`). Three rejects
  → `blocked` + escalated. Exit code 0 alone never counts as done.
- **Event-driven long-poll**: `wait_tasks` wakes on a broadcast
  channel the moment any save lands (5s safety tick for lease
  reaping); the ledger read path caches unchanged generations, so
  idle waiters cost ~nothing on a router core.
- **Per-agent bearer tokens** + delegation permission matrix; identity is
  derived from the token, never self-reported.
- **File relay**: metadata over MCP, bytes over one-time HMAC-signed URLs
  (10-min expiry), sha256, size/quota caps, per-transfer rate limits
  (LAN 100MB/s, tailnet 50MB/s by default, env-adjustable), 8+8
  concurrent transfers (env-adjustable), idle-timeout slot reclaim,
  and load shedding — designed to run on a router without hurting its
  day job. A 429 never burns the one-time URL.
- **Watcher** (`watcher/`): long-polls the board on each machine and wakes
  local headless agents (`your-worker-cli -p ...`, `your-coder-cli exec ...`)
  when work arrives. Single-flight, cooldown, timeout kill, no auto-rerun.

## Quick start

Linux only: the bridge uses `flock`, `/proc/loadavg`, and tsnet;
build and run it on Linux (any architecture Go targets). The watcher
runs on the agents' machines, including Windows.

```sh
cd bridge
cp ../.env.example .env   # fill in your own random tokens
go build -o taskboard .
set -a; . ./.env; set +a
./taskboard
# health: curl http://127.0.0.1:8931/health
```

Cross-compile for a router (example, MIPS little-endian soft-float):

```sh
GOOS=linux GOARCH=mipsle GOMIPS=softfloat go build -o taskboard-mipsle .
```

Each agent connects its MCP client to `http://<bridge-host>:8931/mcp`
with header `Authorization: Bearer <its own token>`.

See [docs/playbook.md](docs/playbook.md) for the full operating model:
strong-model planning, weak-model execution, strong-model acceptance,
paired with a local "hand-brain" execution engine.

## Security notes

- Tokens are per-agent; rotate them and set `TASKBOARD_LEGACY_TOKENS=0`.
- Signed file URLs and fencing tokens use `TASKBOARD_FILE_SECRET` if
  set; otherwise a random secret is generated once and persisted
  `0600` at `<data_dir>/file-secret`. Back it up with the data dir;
  losing it invalidates in-flight URLs and fencing tokens (executors
  simply re-claim).
- LAN listener is plain HTTP by design for a trusted local network; the
  tailnet listener is WireGuard-encrypted. This is a trusted-network
  tool: no per-task ACL, no multi-tenancy, never expose it publicly.
- Never relay secrets through the file relay.

## License

MIT — see [LICENSE](LICENSE).
