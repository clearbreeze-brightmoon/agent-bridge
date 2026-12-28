#!/usr/bin/env node
// Watcher for taskboard 0.4.6: long-polls the router board (LAN),
// wakes local headless agents when a task is assigned to them.
//
// Agents (HandBrain-proven headless entries):
//   worker -> your-worker-cli -p <prompt> --output-format json
//   coder     -> your-coder-cli exec <prompt>
// The agent itself claims/submits via its own taskboard MCP config;
// the watcher only wakes it with the task_id and verifies afterwards
// that the task left "pending" (log-only, never auto-reruns).
//
// Config via environment (tokens NEVER hardcoded):
//   TASKBOARD_URL            default http://192.168.1.1:8931
//   TASKBOARD_TOKEN_WORKER / TASKBOARD_TOKEN_CODER   per-agent tokens
//   WATCH_AGENTS             default "worker,coder"
//   WORKER_CMD            JSON array template, {prompt} placeholder
//                            default ["your-worker-cli","-p","{prompt}","--output-format","json"]
//   CODER_CMD                default ["coder","exec","{prompt}"]
//   WATCH_CWD                working dir for spawned agents (default: user home dir)
//   WATCH_TIMEOUT_MIN        kill agent after N minutes (default 30)
//   WATCH_LOG                log file (default ./watcher.log next to script)
//   WATCH_STATE              cursor state file (default ./watcher-state.json)
//   WATCH_RPC_TIMEOUT_MS     board RPC timeout (default 70000, covers 55s long-poll)
//   WATCH_LOG_MAX_BYTES      rotate log past this size (default 1048576, keeps .1)
//
// Safety: only wakes agents for tasks assigned to them; single-flight
// per agent; seq cursor dedup; cooldown; child timeout kill; logs local.
import fs from "fs";
import path from "path";
import os from "os";
import { spawn, spawnSync } from "child_process";
import { fileURLToPath } from "url";
const __dirname = path.dirname(fileURLToPath(import.meta.url));

const BOARD = (process.env.TASKBOARD_URL || "http://192.168.1.1:8931").replace(/\/$/, "");
const AGENTS = (process.env.WATCH_AGENTS || "worker,coder").split(",").map(s => s.trim()).filter(Boolean);
const TIMEOUT_MS = (parseInt(process.env.WATCH_TIMEOUT_MIN || "30", 10)) * 60 * 1000;
const LOG_FILE = process.env.WATCH_LOG || path.join(__dirname, "watcher.log");
const STATE_FILE = process.env.WATCH_STATE || path.join(__dirname, "watcher-state.json");
const CWD = process.env.WATCH_CWD || os.homedir();
const HEARTBEAT_FILE = process.env.WATCH_HEARTBEAT || path.join(__dirname, "watcher-heartbeat.json");

const DEFAULT_CMD = {
  worker: ["your-worker-cli", "-p", "{prompt}", "--output-format", "json"],
  coder: ["your-coder-cli", "exec", "{prompt}"],
};

const LOG_MAX = parseInt(process.env.WATCH_LOG_MAX_BYTES || "1048576", 10);
// Never persist secrets: strip bearer tokens / token-looking values.
function redact(msg) {
  return String(msg)
    .replace(/Bearer\s+\S+/gi, "Bearer <redacted>")
    .replace(/(TASKBOARD_TOKEN_\w+|token|secret|password)(\s*[:=]\s*)\S+/gi, "$1$2<redacted>");
}
function log(msg) {
  const line = `[${new Date().toISOString()}] ${redact(msg)}`;
  console.log(line);
  try {
    try {
      if (fs.statSync(LOG_FILE).size > LOG_MAX) fs.renameSync(LOG_FILE, LOG_FILE + ".1");
    } catch (_) {}
    fs.appendFileSync(LOG_FILE, line + "\n");
  } catch (_) {}
}

function tokenFor(agent) {
  return process.env["TASKBOARD_TOKEN_" + agent.toUpperCase()] || "";
}

function cmdFor(agent) {
  const raw = process.env[agent.toUpperCase() + "_CMD"];
  if (raw) {
    try { return JSON.parse(raw); } catch (e) { log(`bad ${agent}_CMD JSON, using default`); }
  }
  return DEFAULT_CMD[agent];
}

let state = { cursors: {}, handled: {} };
try { state = JSON.parse(fs.readFileSync(STATE_FILE, "utf8")); } catch (_) {}
function saveState() {
  // Atomic: tmp + fsync + rename, so a crash never leaves torn JSON.
  const tmp = STATE_FILE + ".tmp";
  try {
    const fd = fs.openSync(tmp, "w");
    try { fs.writeSync(fd, JSON.stringify(state, null, 2)); fs.fsyncSync(fd); }
    finally { fs.closeSync(fd); }
    fs.renameSync(tmp, STATE_FILE);
  } catch (e) { log("state save failed: " + e.message); }
}

const RPC_TIMEOUT_MS = parseInt(process.env.WATCH_RPC_TIMEOUT_MS || "70000", 10);
async function rpc(agent, name, args) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), RPC_TIMEOUT_MS);
  let res;
  try {
    res = await fetch(BOARD + "/mcp", {
      method: "POST",
      headers: { "Content-Type": "application/json", "Authorization": "Bearer " + tokenFor(agent) },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args || {} } }),
      signal: ctrl.signal,
    });
  } catch (e) {
    if (e.name === "AbortError") throw new Error(`board RPC ${name} timed out after ${RPC_TIMEOUT_MS}ms`);
    throw e;
  } finally { clearTimeout(timer); }
  if (!res.ok) throw new Error("board HTTP " + res.status);
  const out = await res.json();
  const text = out.result.content[0].text;
  if (out.result.isError) throw new Error(text);
  return JSON.parse(text);
}

// Child env allowlist (S-05): a spawned agent gets ONLY its own
// taskboard token plus runtime/proxy basics — never other agents'
// tokens (previously env: process.env leaked every token to every
// child, so a prompt-injected agent could impersonate its peers).
const CHILD_ENV_ALLOW = [
  "PATH", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA",
  "SystemRoot", "windir", "ComSpec", "PATHEXT", "TEMP", "TMP",
  "LANG", "LC_ALL", "TERM",
  "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
  "http_proxy", "https_proxy", "no_proxy",
  "TASKBOARD_URL", "WATCH_CWD",
];
function childEnv(agent) {
  const env = {};
  for (const k of CHILD_ENV_ALLOW) {
    if (process.env[k] !== undefined) env[k] = process.env[k];
  }
  const own = "TASKBOARD_TOKEN_" + agent.toUpperCase();
  if (process.env[own]) env[own] = process.env[own];
  return env;
}

// --- Windows-safe spawn (0.4.6) ---
// shell:true hands the argv to cmd.exe UNESCAPED: a prompt with
// spaces is split into many args and "steer_pending>0" can trigger
// output redirection. Instead: no shell at all for real executables;
// for .cmd/.bat shims (npm-style CLIs, which Node refuses to spawn
// directly) go through cmd.exe explicitly with every argument
// quoted per MSVC rules and windowsVerbatimArguments, so cmd sees
// exactly the argv we built. Inside double quotes cmd does not
// treat >, <, &, |, ^ as operators.
function quoteWinArg(arg) {
  const s = String(arg);
  if (s !== "" && !/[\s"&|<>^%]/.test(s)) return s;
  // MSVC quoting: backslashes before a quote (or at the end) double,
  // embedded quotes are backslash-escaped.
  return '"' + s.replace(/(\\*)"/g, "$1$1\\\"").replace(/(\\+)$/, "$1$1") + '"';
}
function spawnAgent(argv, opts) {
  if (process.platform !== "win32") return spawn(argv[0], argv.slice(1), opts);
  if (/\.(exe|com)$/i.test(argv[0])) return spawn(argv[0], argv.slice(1), opts);
  const cmdline = argv.map(quoteWinArg).join(" ");
  return spawn(process.env.ComSpec || "cmd.exe", ["/d", "/s", "/c", '"' + cmdline + '"'],
    { ...opts, windowsVerbatimArguments: true });
}
// Kill the whole tree (0.4.6): child.kill() on Windows only kills
// the cmd.exe wrapper and leaves the real CLI running orphaned.
function killTree(child) {
  if (!child || child.exitCode !== null) return;
  if (process.platform === "win32" && child.pid) {
    try {
      const r = spawnSync("taskkill", ["/PID", String(child.pid), "/T", "/F"],
        { windowsHide: true, timeout: 10000 });
      if (r.status === 0) return;
    } catch (_) {}
  }
  try { child.kill("SIGKILL"); } catch (_) {}
}

const running = {};   // agent -> child process (single-flight)
const cooldown = {};  // agent -> timestamp
const retries = {};   // task id -> wake attempts (max 3, then leave for human)
const queue = {};     // agent -> [task] waiting for single-flight slot

function wake(agent, task) {
  if (running[agent] || Date.now() - (cooldown[agent] || 0) < 15000) {
    queue[agent] = queue[agent] || [];
    if (!queue[agent].some(t => t.id === task.id)) queue[agent].push(task);
    log(`${agent} busy/cooldown, queued ${task.id} (depth ${queue[agent].length})`);
    return;
  }
  const cmd = cmdFor(agent);
  if (!cmd) { log(`no command template for ${agent}`); return; }
  // Prompt carries ONLY the task_id (S-05): task.title is cross-agent
  // input and must not reach a shell command line; the agent reads the
  // title/instructions itself via get_task after claiming.
  const prompt =
    `任务板有派给你的任务 ${task.id}。` +
    `请用 taskboard MCP：claim_task 领单（记下 fencing_token），get_task 读 instructions 后干活，` +
    `长任务每 5 分钟 heartbeat 一次并带 task_id 续 lease（或 renew_lease 带 fencing_token），否则 15 分钟 lease 过期会被回收、提交被拒；` +
    `每个里程碑 report_progress 上报进度（note 一行），回复里 steer_pending>0 就立刻 check_steer 读纠偏、按纠偏调整后 ack_steer；` +
    `长产物用 upload_file 上传挂 task_id，最后 submit_result 提交（带 fencing_token、result、evidence；` +
    `如任务带 verify 命令，先在本地跑通并附 verify_result{passed:true}）。` +
    `红线：不改路由器/网络配置除非任务明确要求；密钥不进回执。`;
  const argv = cmd.map(a => a.replace("{prompt}", prompt).replace("{task_id}", task.id));
  log(`waking ${agent} for ${task.id}: ${argv[0]} ...`);
  cooldown[agent] = Date.now();
  const child = spawnAgent(argv, {
    cwd: CWD, windowsHide: true,
    env: childEnv(agent),
  });
  running[agent] = child;
  const killTimer = setTimeout(() => {
    log(`${agent} timeout ${TIMEOUT_MS / 60000}min, killing tree (task ${task.id})`);
    killTree(child);
  }, TIMEOUT_MS);
  let out = "";
  child.stdout.on("data", d => { out += d; if (out.length > 200000) out = out.slice(-200000); });
  child.stderr.on("data", d => { out += d; if (out.length > 200000) out = out.slice(-200000); });
  child.on("error", e => log(`${agent} spawn error: ${e.message} (CLI installed/logged in?)`));
  child.on("close", async code => {
    clearTimeout(killTimer);
    delete running[agent];
    // Agent output may contain secrets/task content: log size only.
    log(`${agent} exited code=${code} task=${task.id}; output ${out.length} bytes (not logged)`);
    try {
      const t = await rpc(agent, "get_task", { task_id: task.id });
      log(`verify ${task.id}: status=${t.status}`);
      if (t.status === "pending") {
        retries[task.id] = (retries[task.id] || 0) + 1;
        if (retries[task.id] <= 3) {
          log(`retry ${retries[task.id]}/3 for ${task.id} after 30s (agent did not claim)`);
          setTimeout(() => wake(agent, task), 30000);
        } else {
          log(`giving up auto-wake for ${task.id} after 3 retries; needs human/agent check (MCP config? login?)`);
          state.handled[task.id] = "gave_up"; saveState();
        }
      } else {
        state.handled[task.id] = t.status; saveState();
      }
    } catch (e) { log("verify failed: " + e.message); }
    const next = (queue[agent] || []).shift();
    if (next) setTimeout(() => wake(agent, next), 16000);
  });
}

// Independent heartbeat (0.4.4): a 30s timer outside the poll loop
// writes a heartbeat file the guard task can check. If the whole
// process tree is killed (see watcher/README: Windows console host),
// the file goes stale and the guard relaunches the watcher.
let hbOk = 0, hbFail = 0;
setInterval(() => {
  try {
    fs.writeFileSync(HEARTBEAT_FILE, JSON.stringify({
      pid: process.pid, last_ok: new Date().toISOString(),
      ok_count: ++hbOk, fail: hbFail,
    }));
  } catch (_) { hbFail++; }
}, 30000).unref?.();
// Uncaught errors: exit so the runner/guard restarts a clean process
// instead of limping with corrupt in-memory state.
process.on("uncaughtException", e => { log("uncaught: " + e.message); process.exit(1); });
process.on("unhandledRejection", e => { log("unhandled rejection: " + (e && e.message)); process.exit(1); });

async function watchAgent(agent) {
  if (!tokenFor(agent)) { log(`no token env for ${agent}, skipping (set TASKBOARD_TOKEN_${agent.toUpperCase()})`); return; }
  let cursor = state.cursors[agent] || 0;
  let backoffMs = 10000;
  log(`watching ${agent} on ${BOARD}, cursor=${cursor}`);
  for (;;) {
    try {
      const r = await rpc(agent, "wait_tasks", { cursor, timeout_seconds: 55 });
      backoffMs = 10000; // healthy poll resets backoff
      if (typeof r.cursor === "number" && r.cursor > cursor) {
        cursor = r.cursor;
        state.cursors[agent] = cursor;
        saveState();
      }
      for (const t of r.pending_for_you || []) {
        if (state.handled[t.id] === "gave_up") continue;
        if (state.handled[t.id] && state.handled[t.id] !== "pending") continue;
        // NOTE: do NOT mark handled before wake succeeds; verify step marks it.
        wake(agent, t);
      }
      // heartbeat presence (also surfaces pending count)
      rpc(agent, "heartbeat", { status: running[agent] ? "working" : "idle" }).catch(() => {});
    } catch (e) {
      // Exponential backoff (10s -> 5min cap), never exit on poll
      // errors: a board/network outage must not kill the watcher.
      log(`${agent} poll error: ${e.message}; retry in ${backoffMs / 1000}s`);
      await new Promise(r => setTimeout(r, backoffMs));
      backoffMs = Math.min(backoffMs * 2, 300000);
    }
  }
}

log(`taskboard watcher start; board=${BOARD} agents=${AGENTS.join(",")}`);
for (const agent of AGENTS) watchAgent(agent);
