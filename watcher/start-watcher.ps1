# Taskboard watcher launcher (Windows PowerShell).
# Tokens come from environment variables only - set them once per user:
#   setx TASKBOARD_TOKEN_WORKER "<token from user>"
#   setx TASKBOARD_TOKEN_CODER     "<token from user>"
# Optional: setx TASKBOARD_URL "http://192.168.1.1:8931"
#           setx WATCH_CWD "D:\work"
# Then run:  powershell -ExecutionPolicy Bypass -File .\start-watcher.ps1
# Auto-start at logon (optional): create a Task Scheduler task running
# this script, or drop a shortcut in shell:startup.

$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path

if (-not $env:TASKBOARD_TOKEN_WORKER -and -not $env:TASKBOARD_TOKEN_CODER) {
    Write-Host "No agent tokens in environment. Set TASKBOARD_TOKEN_WORKER / TASKBOARD_TOKEN_CODER first (see header)."
    exit 1
}

$node = Get-Command node -ErrorAction SilentlyContinue
if (-not $node) {
    # Worker bundles node; adjust path if yours differs
    $candidates = Get-ChildItem "$env:USERPROFILE\.worker\binaries\node\versions\*\node.exe" -ErrorAction SilentlyContinue
    if ($candidates) { $node = $candidates[0].FullName }
}
if (-not $node) { Write-Host "node not found in PATH"; exit 1 }
$nodeExe = if ($node -is [string]) { $node } else { $node.Source }

# Runner loop (0.4.4): restart node on exit, log the exit code.
# Install via install-watcher-task.ps1 so this console is hosted by
# conhost --headless, not WindowsTerminal (host exit would kill the
# whole tree with 0xC000013A; see that script).
while ($true) {
    Write-Host "Starting taskboard watcher with $nodeExe ..."
    & $nodeExe (Join-Path $here "watcher.mjs")
    Write-Host "watcher node exited code=$LASTEXITCODE; restart in 5s"
    Start-Sleep -Seconds 5
}
