# Watcher guard (0.4.4): run every minute from Task Scheduler.
# Relaunches the watcher if its heartbeat file is stale (>180s) or
# missing. The guard must NOT share a console host with the watcher
# (see install-watcher-task.ps1: conhost --headless), otherwise one
# host exit kills both and nothing self-heals.
$ErrorActionPreference = "SilentlyContinue"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$hb = Join-Path $here "watcher-heartbeat.json"
$stale = $true
if (Test-Path $hb) {
    $age = (Get-Date) - (Get-Item $hb).LastWriteTime
    if ($age.TotalSeconds -lt 180) { $stale = $false }
}
if ($stale) {
    Start-ScheduledTask -TaskName "TaskboardWatcher"
}
