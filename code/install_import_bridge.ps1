$ErrorActionPreference = 'Stop'
$hostName = 'local.invest.download'
$folder = Join-Path $env:LOCALAPPDATA 'Invest\DownloadBridge'
$exe = Join-Path $folder 'ImportBridge.exe'
$manifest = Join-Path $folder 'host.json'
$registry = "HKCU:\Software\Google\Chrome\NativeMessagingHosts\$hostName"
if ((Test-Path $registry) -and (Get-Item $registry).GetValue('') -ne $manifest) {
    throw 'Another application already registered this name.'
}
$origins = foreach ($name in 'tx_extension','chip_reports_extension') {
    # Chrome uses the absolute unpacked extension path on Windows.
    $path = (Resolve-Path (Join-Path $PSScriptRoot $name)).Path
    $sha = [Security.Cryptography.SHA256]::Create()
    $digest = $sha.ComputeHash([Text.Encoding]::Unicode.GetBytes($path))
    $sha.Dispose()
    $id = -join ($digest[0..15] | ForEach-Object {
        [char](97 + ($_ -shr 4))
        [char](97 + ($_ -band 15))
    })
    "chrome-extension://$id/"
}
New-Item -ItemType Directory -Path $folder -Force | Out-Null
$compiler = "$env:WINDIR\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
& $compiler /nologo /target:winexe "/out:$exe" "$PSScriptRoot\ImportBridge.cs"
if ($LASTEXITCODE -ne 0) { throw 'Bridge compilation failed' }
$utf8 = New-Object System.Text.UTF8Encoding($false)
[IO.File]::WriteAllText((Join-Path $folder 'root.txt'), (Split-Path $PSScriptRoot -Parent), $utf8)
$config = @{name=$hostName; description='Invest local download import'; path=$exe; type='stdio'; allowed_origins=@($origins)}
[IO.File]::WriteAllText($manifest, ($config | ConvertTo-Json), $utf8)
New-Item -Path $registry -Force | Out-Null
Set-Item -Path $registry -Value $manifest
Write-Output 'Registered windowless local import for two extensions.'
