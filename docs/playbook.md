# Playbook: Bridge + Local Hand-Brain Engine

Applies to bridge version 0.4.6.

How to run a multi-agent system where a strong model plans, weaker/faster
models execute, and the strong model accepts — across machines and
locations.

## The idea in one line

Move the *bridge* (task ledger + state machine) to an always-on box;
keep the *hands and brain* (execution, worktrees, tests, review) local
to each machine. The bridge speaks MCP, so any MCP-capable agent can join.

## Layers

1. **Bridge (this repo, `bridge/`)** — shared ledger. Tasks, leases,
   fencing, two acceptance gates, event log, presence, file relay,
   long-poll wake-up. Runs anywhere always-on (router, mini-PC, VPS).
2. **Local execution engine ("hand-brain")** — on each machine:
   - *Brain*: decomposes the task, writes the plan, reviews results.
   - *Hand*: a headless CLI agent that edits code / runs commands in an
     isolated worktree (branch per task).
   - *Gate 1 (verify)*: deterministic check commands must all pass.
   - *Gate 2 (creator acceptance)*: the creator (or host) accepts or
     rejects the submission; a review verdict of `block` in the
     submission data also stops acceptance. Run a fresh, read-only
     reviewer session before accepting when the stakes warrant it —
     that discipline lives in your process, the bridge enforces only
     who may accept (never the executor itself). Exit code 0 is never
     sufficient evidence of completion.
3. **Watcher (`watcher/`)** — wakes local headless agents when the board
   assigns them work; verifies afterwards that the task left `pending`.

## Roles and delegation

- `host` — the organizer facing the user: turns requests into tasks,
  dispatches, collects receipts, reports. Peer of `brain` in the
  workflow, but a built-in privileged role in code (may accept/
  reject/cancel/requeue/provide-input on any task, sees all events);
  the privilege does not transfer if you rename or remove it.
- `brain` — strong model: design, architecture, hard problems, review.
  Delegates implementation to `coder`/`worker`.
- `coder` — mid/strong coding agent: implements, may delegate grunt work.
- `worker` — fast/cheap executor: builds, tests, assets, chores.
- `server` — programs on a server (data pipelines, backends, monitors).

Delegation depth is capped (3). Every delegated task must carry
`expected_output` — the bridge refuses tasks without one, because
vague tasks are the top failure mode of multi-agent systems. A
`verify` checklist is strongly recommended but optional in the
bridge (it cannot run your checks for you); when present, the
executor runs it locally and reports `verify_result` with the
submission, and the creator weighs that at acceptance.

## Task lifecycle

```
delegate_task → pending → claim_task (lease+fencing) → working
  → submit_result (evidence + verify_result + review) → in_review
  → accept_task (gate check) → done
  → reject_task (feedback) → back to claimed; 3 rejects → blocked+escalated
```

Side channels: `handoff_task`/`ack_handoff` (peer transfer),
`ask_agent` (question without transferring ownership),
`request_input`/`provide_input` (pause for info or human approval).

## Progress and steering (long tasks)

A delegated task is a black box until submission; on long work that is
where the money burns. Two cheap mechanisms fix it:

1. **Executor reports milestones** — `report_progress(task_id, note,
   next, percent)` after each sub-step. Notes are one line ("module A
   done, wiring B"), memory-only on the bridge, merged if sent faster
   than once per 30s. `list_tasks`/`get_task` show the latest note and
   its age; stale (>3 min) means the executor may be stuck.
2. **Strong model course-corrects** — `steer_task(task_id, message,
   level)` drops a correction in the task's steer box. Only the task
   creator or a steer role (default `host`/`brain`) may steer.
   `report_progress` and `heartbeat` replies carry `steer_pending`, so
   the executor knows to `check_steer` at its next milestone, adjust,
   and `ack_steer`. Delivery is cooperative (next milestone), not an
   interrupt: headless executors have no live session to inject into,
   and killing/restarting loses context.

   Steer semantics are fixed: **at-least-once** — `check_steer`
   returns every unacked message (flagged `redelivered` on repeats;
   dedupe by id), a message leaves the box only via `ack_steer` or
   24h expiry, and add/ack are appended to `steer.log` (fsynced,
   compacted at 256KiB) so unacked corrections survive bridge
   restarts and power cuts. `TASKBOARD_STEER_LOG=off` restores
   memory-only behavior.

   **Steer idempotency contract** (0.4.2):

   - Message ids are stable: an id never changes across redelivery
     or bridge restart. Executors dedupe by id, always — the
     `redelivered` flag is a hint, not a guarantee (it resets on
     restart).
   - Senders pass `idempotency_key` (one stable key per distinct
     correction, e.g. `corr-<task>-<n>`). Same task+sender+key maps
     to the same message id: a retry while it sits in the box
     returns `deduped: true` and queues nothing; a retry after the
     executor acked, within 24h, returns `deduped: true`,
     `state: "acked"`, and does not re-queue. The dedupe window
     (ack tombstones) survives restart and log compaction. After
     24h the key may be reused. Without a key, every `steer_task`
     call is a new message — a blind retry duplicates the correction.
   - Ack timing: `ack_steer` only **after** the correction is
     applied or consciously rejected (`applied: false` + reason in
     the next progress note). Ack is deletion; acking on receipt
     silently downgrades delivery to at-most-once. Repeat acks are
     harmless no-ops returning `acked: 0`.
   - Expiry is wall-clock: unacked corrections die 24h after
     creation. A forward clock jump expires early; a backward jump
     never drops a correction early.
   - Capacity (0.4.3): at most 256 tasks may hold unacked
     corrections. `steer_task` for a new task beyond that is
     rejected loudly (nothing queued, nothing logged) — unacked
     boxes are never silently evicted. Ack or expiry frees slots.
   - Log replay (0.4.3): a corrupt `steer.log` (anything beyond a
     torn final line from a power cut) refuses startup instead of
     starting with partial boxes; `doctor` catches it at the
     upgrade gate. Inspect/quarantine the log by hand.

   **Ledger durability** (0.4.2): saves are atomic
   (tmp+fsync+rename+directory fsync), two backup generations
   rotate by rename (`tasks.json.bak`, `.bak2`, zero extra writes),
   and an embedded SHA-256 checksum + generation counter catch
   torn writes that still parse as JSON. Corruption falls back
   newest-first and restores; all-generations-corrupt refuses to
   start empty. Hand-editing `tasks.json` invalidates the checksum
   (edit via tools, or delete `_checksum`). A single-instance
   flock on `tasks.json.lock` refuses a second board process on
   one ledger (`TASKBOARD_INSTANCE_LOCK=off` overrides); `doctor`
   and `/health` probe read-only and never write.

Economics: the overseer reads one-line summaries, not diffs, so
planning + steering + acceptance costs roughly 1–3% of the executor's
token volume. Steering cannot undo finished work — the acceptance
gates remain the primary quality mechanism; steering just stops a
long task from spending an hour in the wrong direction.

Roster changes are env-only: `TASKBOARD_AGENTS=laptop,reviewer`,
`TASKBOARD_DELEGATE_REVIEWER=laptop`, `TASKBOARD_STEER_AGENTS=host,brain,reviewer`,
plus one `TASKBOARD_TOKEN_<ID>` per agent (minimum 16 chars;
placeholder/duplicate/short tokens refuse startup). Restart the
bridge; no rebuild. Unset `TASKBOARD_DELEGATE_<ID>` keeps the seed
row; set-but-empty (`TASKBOARD_DELEGATE_BRAIN=`) revokes that
agent's delegation entirely, seed rows included. Same for
`TASKBOARD_STEER_AGENTS=` (no steer roles).

Rules that keep it honest:

- Evidence must be verifiable: command output, file hashes, links —
  not "done, trust me".
- Long artifacts go to files; receipts carry summary + path only.
- A task that cannot finish says so (`unfinished`) instead of faking it.
- The same failed path is never retried blindly; change approach or
  escalate.

## Strong-with-weak, concretely

Example — building a small game/app:

1. `host` turns the user's idea into board tasks with acceptance criteria.
2. `brain` claims the design task, returns design doc + interface specs.
3. `coder` implements modules locally, opening sub-agents for parallel
   pieces, running verify gates per module.
4. `worker` generates assets, builds packages, runs device tests,
   uploads artifacts via the file relay.
5. `server` hosts backend/leaderboard/monitoring.
6. `brain` (or `host`) accepts each module against the checklist;
   rejects go back with concrete feedback, max 3 rounds, then escalate
   to the user.

When to use sub-agents instead: same-machine, tightly-coupled coding
where context loss hurts. When to use the bridge: cross-vendor,
cross-location, long-running, or anything needing an audit trail.

## Deployment sketch

1. Build the bridge for your always-on box (see README quick start).
2. Generate one random token per agent; put them in `.env` on the bridge
   and in each agent's MCP client config. Never commit real tokens.
3. Approve the bridge node in your tailnet; disable key expiry for
   always-on nodes; keep the node from becoming a subnet router/exit
   unless you intend that.
4. Install the watcher on each machine; point `TASKBOARD_URL` at the
   bridge LAN address; set per-agent tokens and CLI templates.
5. Back up the bridge data dir daily; health-check it on a schedule and
   alert only on change (plus a periodic "still alive" if silent too long).

## Guardrails

- The bridge host's day job comes first: rate-limit file relay, cap
  concurrency, shed load under pressure.
- Per-agent tokens + permission matrix; rotate on a schedule.
- File relay is for artifacts, never secrets.
- Human approval gates for spending money, publishing, or new permissions.

## Operations notes (0.4.6)

- **Trusted network only**: one operator, tailnet + trusted LAN.
  Any token holder can read all tasks/files; gates are workflow
  discipline, not a security boundary. Never expose publicly.
- **File relay defaults**: 8 uploads + 8 downloads concurrent
  (`TASKBOARD_UPLOAD_CONCURRENCY`/`TASKBOARD_DOWNLOAD_CONCURRENCY`),
  per-transfer caps LAN 100MB/s / tailnet 50MB/s
  (`TASKBOARD_LAN_RATE_MB_S`/`TASKBOARD_TAILNET_RATE_MB_S`), 60s idle
  timeout frees stuck slots, 429 does not burn the one-time URL.
  Load circuit breaker (halve, then pause) still guards the router.
- **File secret**: env `TASKBOARD_FILE_SECRET`, else auto-generated
  and persisted `0600` at `<data_dir>/file-secret`. Back up the data
  dir including that file.
- **Legacy submit_receipt** enforces owner+fencing+claimed/working
  and routes `done` to `in_review`; `submit_result` requires
  non-empty result and evidence.

## Operations notes (0.4.4)

- **Dual-stack DNS hijack**: if the router intercepts DNS for a
  transparent proxy, intercept IPv6 DNS too, not only IPv4.
  Enabling IPv6 direct routing while only hijacking IPv4:53 lets
  phones resolve via the ISP IPv6 DNS, get poisoned answers, and
  time out direct-connecting -- while IPv4-only desktops look fine.
  Redirect IPv6:53 to the proxy DNS listener as well, then verify
  both stacks after every proxy mode switch.
- **Windows watcher host kill**: see watcher/README (conhost
  --headless). A hidden console is still a console; whoever hosts
  it can kill the whole tree.
- **Reviewer role by config**: adding a reviewer agent is an env
  change, no code: `TASKBOARD_AGENTS=reviewer`,
  `TASKBOARD_DELEGATE_REVIEWER=worker,laptop`,
  `TASKBOARD_STEER_AGENTS=host,reviewer`, plus its own token env.
  Run `taskboard doctor` as the gate before restarting the board.
