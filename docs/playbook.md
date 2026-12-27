# Playbook: Bridge + Local Hand-Brain Engine

Applies to bridge version 0.3.1.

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
2. **Local execution engine ("hand-brain")** — on each desktop:
   - *Brain*: decomposes the task, writes the plan, reviews results.
   - *Hand*: a headless CLI agent that edits code / runs commands in an
     isolated worktree (branch per task).
   - *Gate 1 (verify)*: deterministic check commands must all pass.
   - *Gate 2 (independent review)*: a fresh, read-only reviewer session
     must return `pass`; `block` sends the task back. Exit code 0 is
     never sufficient evidence of completion.
3. **Watcher (`watcher/`)** — wakes local headless agents when the board
   assigns them work; verifies afterwards that the task left `pending`.

## Roles and delegation

- `host` — the organizer facing the user: turns requests into tasks,
  dispatches, collects receipts, reports. Peer of `brain`, not above it.
- `brain` — strong model: design, architecture, hard problems, review.
  Delegates implementation to `coder`/`worker`.
- `coder` — mid/strong coding agent: implements, may delegate grunt work.
- `worker` — fast/cheap executor: builds, tests, assets, chores.
- `server` — programs on a server (data pipelines, backends, monitors).

Delegation depth is capped (3). Every delegated task must carry
`expected_output` and a `verify` checklist — vague tasks are the top
failure mode of multi-agent systems, so the bridge refuses them.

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
4. Install the watcher on each desktop; point `TASKBOARD_URL` at the
   bridge LAN address; set per-agent tokens and CLI templates.
5. Back up the bridge data dir daily; health-check it on a schedule and
   alert only on change (plus a periodic "still alive" if silent too long).

## Guardrails

- The bridge host's day job comes first: rate-limit file relay, cap
  concurrency, shed load under pressure.
- Per-agent tokens + permission matrix; rotate on a schedule.
- File relay is for artifacts, never secrets.
- Human approval gates for spending money, publishing, or new permissions.
