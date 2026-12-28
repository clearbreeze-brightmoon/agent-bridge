# Install watcher + guard as scheduled tasks (0.4.4).
#
# Why conhost --headless: on Windows 11 the default terminal
# delegation hosts every hidden PowerShell console inside one
# session-level WindowsTerminal.exe process. When that host exits,
# all hosted consoles get CTRL_CLOSE_EVENT and the whole process
# tree dies with 0xC000013A -- watcher and guard together, so
# nothing self-heals and RestartOnFailure does not fire.
# Launching via `conhost.exe --headless` keeps the watcher out of
# the WindowsTerminal host entirely.
#
# Run once, elevated not required (per-user tasks):
#   powershell -ExecutionPolicy Bypass -File .\install-watcher-task.ps1
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path

function Register-HeadlessTask($Name, $Script, $Triggers) {
    $action = New-ScheduledTaskAction -Execute "conhost.exe" `
        -Argument "--headless powershell.exe -NoProfile -ExecutionPolicy Bypass -File `"$Script`"" `
        -WorkingDirectory $here
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Hours 0) `
        -MultipleInstances IgnoreNew -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
    Register-ScheduledTask -TaskName $Name -Action $action -Trigger $Triggers `
        -Settings $settings -Force | Out-Null
    Write-Host "registered $Name"
}

# Watcher: at logon + every minute (IgnoreNew makes the repeat a
# no-op while healthy, and a relaunch within 60s after a kill).
$watcherTriggers = @(
    (New-ScheduledTaskTrigger -AtLogOn),
    (New-ScheduledTaskTrigger -Once -At (Get-Date) `
        -RepetitionInterval (New-TimeSpan -Minutes 1) `
        -RepetitionDuration (New-TimeSpan -Days 3650))
)
Register-HeadlessTask "TaskboardWatcher" (Join-Path $here "start-watcher.ps1") $watcherTriggers

# Guard: every minute, checks heartbeat freshness.
$guardTrigger = New-ScheduledTaskTrigger -Once -At (Get-Date) `
    -RepetitionInterval (New-TimeSpan -Minutes 1) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
Register-HeadlessTask "TaskboardWatcherGuard" (Join-Path $here "guard-watcher.ps1") @($guardTrigger)

Start-ScheduledTask -TaskName "TaskboardWatcher"
Write-Host "watcher started; check watcher-heartbeat.json advances every 30s"
