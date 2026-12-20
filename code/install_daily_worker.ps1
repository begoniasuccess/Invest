# Install for this interactive user only, without storing credentials.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root '.venv\Scripts\pythonw.exe'
if (!(Test-Path -LiteralPath $python)) {throw 'Project Python is missing'}
$name = 'Invest-Daily-Local'
$user = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $python -Argument '-B code\daily_worker.py' -WorkingDirectory $root
$login = New-ScheduledTaskTrigger -AtLogOn -User $user
$timer = New-ScheduledTaskTrigger -Once -At ([datetime]::Today.AddMinutes(2)) -RepetitionInterval (New-TimeSpan -Minutes 30)
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero)
$existing = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($existing) {
    if ($existing.Actions.Execute -ne $python -or $existing.Actions.Arguments -ne $action.Arguments -or $existing.State -eq 'Running') {
        throw 'Task name already in use or running'
    }
}
Register-ScheduledTask -TaskName $name -Action $action -Trigger @($login,$timer) -Settings $settings -Principal $principal -Force | Select-Object TaskName,State
