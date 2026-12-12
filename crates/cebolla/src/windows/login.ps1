# Invoked only by an explicit persistent start or stop. Use the interactive
# user's token, so no password, elevation or machine-wide service is needed.
$ErrorActionPreference = 'Stop'
$user = [Security.Principal.WindowsIdentity]::GetCurrent()
$name = "Cebolla-$($user.User.Value)-$env:CEBOLLA_DOMAIN"
$existing = Get-ScheduledTask -TaskPath '\' | Where-Object TaskName -eq $name
if ($existing -and $existing.Actions.Arguments -ne '--cebolla-launch') {
    throw "Another application owns task $name"
}
if ($env:CEBOLLA_LOGIN -eq 'disable') {
    if ($existing) { Unregister-ScheduledTask -InputObject $existing -Confirm:$false }
    return
}
$action = New-ScheduledTaskAction -Execute $env:CEBOLLA_EXE -Argument '--cebolla-launch'
$principal = New-ScheduledTaskPrincipal -UserId $user.Name -LogonType Interactive -RunLevel Limited
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $user.Name
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
$task = Register-ScheduledTask -TaskName $name -Principal $principal -Action $action -Trigger $trigger -Settings $settings -Force
Start-ScheduledTask -InputObject $task
