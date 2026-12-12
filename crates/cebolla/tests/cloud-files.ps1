# Run after cargo build -p cebolla --example dirfs. Use a separate process so
# that cldflt sees application I/O, not operations by the sync provider itself.
$ErrorActionPreference = 'Stop'
$exe = (Resolve-Path 'target/debug/examples/dirfs.exe').Path
$base = Join-Path ([IO.Path]::GetTempPath()) ("cebolla-" + [guid]::NewGuid())
$source = Join-Path $base CebollaDemo
$root = Join-Path $base 'cebolla/demo/files'
$log = Join-Path $base errors.log
$profileDir = $env:USERPROFILE
$state = $env:XDG_STATE_HOME

function Wait-Until([scriptblock] $test) {
    for ($i = 0; $i -lt 100; $i++) {
        if ($provider.HasExited) { throw 'Provider exited' }
        if (& $test) { return }
        Start-Sleep -Milliseconds 150
    }
    foreach ($dir in @($root, $source)) {
        Get-ChildItem -Force $dir | ForEach-Object {
            Write-Host "$($_.FullName) $($_.Length) $($_.Attributes)"
        }
    }
    throw "Timeout waiting for $test"
}

# ReplaceFile can generate a delete notification for the old placeholder.
# Wait for the replacement to be uploaded and converted before the next edit.
function Wait-ForSave([string] $expected) {
    Write-Host "Verifying $expected after replacement"
    if ([IO.File]::ReadAllText("$root/local") -ne $expected) { throw 'Local replacement failed' }
    Wait-Until {
        try {
            [IO.File]::ReadAllText("$source/local") -eq $expected -and
                ([IO.File]::GetAttributes("$root/local") -band [IO.FileAttributes]::ReparsePoint)
        } catch [IO.FileNotFoundException] {
            $false
        }
    }
    if ([IO.File]::ReadAllText("$root/local") -ne $expected) { throw 'Local save lost' }
}

try {
    $env:USERPROFILE = $base
    $env:XDG_STATE_HOME = $base
    $null = New-Item -ItemType Directory -Path "$source/nested" -Force
    $data = [byte[]]::new(524301)
    [Random]::new(42).NextBytes($data)
    [IO.File]::WriteAllBytes("$source/nested/item", $data)
    [IO.File]::WriteAllText("$source/top", 'first')
    $provider = Start-Process $exe -ArgumentList start -WindowStyle Hidden -PassThru -RedirectStandardError $log
    Wait-Until { Test-Path "$root/nested" }
    if ((Get-Content "$base/cebolla/demo/state/snapshot.json" -Raw).Contains('"item"')) { throw 'Eager listing' }
    if ((Get-FileHash "$root/nested/item").Hash -ne (Get-FileHash "$source/nested/item").Hash) { throw 'Hydration failed' }
    [IO.File]::WriteAllText("$root/local", 'new')
    Wait-Until { Test-Path "$source/local" }
    [IO.File]::WriteAllText("$root/local", 'edited')
    Wait-Until { [IO.File]::ReadAllText("$source/local") -eq 'edited' }
    # Editors save a temporary file beside the document and replace it.
    # Exercise both Windows replace APIs against a synced placeholder.
    [IO.File]::WriteAllText("$root/save.tmp", 'replacement')
    [IO.File]::Move("$root/save.tmp", "$root/local", $true)
    Wait-ForSave 'replacement'
    [IO.File]::WriteAllText("$root/save.tmp", 'second save')
    [IO.File]::Replace("$root/save.tmp", "$root/local", [NullString]::Value)
    Wait-ForSave 'second save'
    if ((Test-Path "$root/save.tmp") -or (Test-Path "$source/save.tmp")) { throw 'Leftover temporary file' }
    Rename-Item "$root/local" renamed
    Wait-Until { Test-Path "$source/renamed" }
    Start-Sleep -Seconds 3
    [IO.File]::WriteAllText("$source/renamed", 'remote')
    Wait-Until { [IO.File]::ReadAllText("$root/renamed") -eq 'remote' }
    Remove-Item -LiteralPath "$root/renamed"
    Wait-Until { !(Test-Path "$source/renamed") }
    # Simulate backend refusal. Windows must see a failed operation, and the
    # local placeholder must stay where it was.
    $lock = [IO.File]::Open("$source/top", 'Open', 'Read', 'Read')
    try {
        $denied = 0
        try { [IO.File]::Move("$root/top", "$root/refused") } catch { $denied++ }
        try { [IO.File]::Delete("$root/top") } catch { $denied++ }
        if ($denied -ne 2 -or !(Test-Path "$root/top")) { throw 'Mutation was not rejected' }
    } finally { $lock.Dispose() }
    Remove-Item -LiteralPath "$source/top"
    Wait-Until { !(Test-Path "$root/top") }
    # With no callback provider, a local disappearance must never be
    # interpreted as consent to remove a remote object.
    $provider.Kill()
    $provider.WaitForExit()
    try { [IO.File]::Delete("$root/nested/item") } catch { }
    $provider = Start-Process $exe -ArgumentList start -WindowStyle Hidden -PassThru -RedirectStandardError "$base/restart.log"
    Wait-Until { Test-Path "$root/nested/item" }
    if (!(Test-Path "$source/nested/item")) { throw 'Replayed an offline delete' }
    & $exe stop
    if ($LASTEXITCODE -ne 0 -or !$provider.WaitForExit(5000)) { throw 'Provider did not stop' }
    & $exe stop
    if ($LASTEXITCODE -ne 0) { throw 'Second stop failed' }
    if (!(Test-Path "$root/nested/item")) { throw 'Stop removed local data' }
    Write-Output 'Windows Cloud Files roundtrip passed'
} finally {
    if ($provider -and !$provider.HasExited) { $provider.Kill(); $provider.WaitForExit() }
    if (Test-Path $log) { Get-Content $log }
    & $exe unregister
    $env:USERPROFILE = $profileDir
    $env:XDG_STATE_HOME = $state
    if ($LASTEXITCODE -eq 0 -and (Resolve-Path $base).Path -eq $base) {
        Remove-Item -LiteralPath $base -Force -Recurse
    }
}
