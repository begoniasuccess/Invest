$ErrorActionPreference = 'Stop'
$name = 'Invest-Chips-Offline'
$python = (Resolve-Path "$PSScriptRoot\..\.venv\Scripts\python.exe").Path
$tick = (Resolve-Path "$PSScriptRoot\chips_tick.py").Path
$user = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$existing = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($existing) { throw 'Task already exists. Check the installed action before changing it.' }
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$shell = (Get-Command powershell.exe).Source
$command = "& '" + $python.Replace("'", "''") + "' -B '" + $tick.Replace("'", "''") + "'; exit $LASTEXITCODE"
$action = New-ScheduledTaskAction -Execute $shell -Argument ('-NoProfile -NonInteractive -WindowStyle Hidden -Command "' + $command + '"') -WorkingDirectory $PSScriptRoot
$periodic = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 5)
$login = New-ScheduledTaskTrigger -AtLogOn -User $user

$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName $name -Action $action -Trigger @($periodic,$login) -Principal $principal -Settings $settings |
    Select-Object TaskName, State
