$ErrorActionPreference = 'Stop'
$name = 'Invest-TX-Offline'
$python = (Resolve-Path "$PSScriptRoot\..\.venv\Scripts\pythonw.exe").Path
$tick = (Resolve-Path "$PSScriptRoot\tx_tick.py").Path
$user = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$existing = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($existing) { throw 'Task already exists. Check the installed action before changing it.' }
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$action = New-ScheduledTaskAction -Execute $python -Argument ('-B "' + $tick + '"') -WorkingDirectory $PSScriptRoot
$periodic = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 5)
$login = New-ScheduledTaskTrigger -AtLogOn -User $user
$daily = New-ScheduledTaskTrigger -Daily -At '19:30'
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName $name -Action $action -Trigger @($periodic,$login,$daily) -Principal $principal -Settings $settings |
    Select-Object TaskName, State
