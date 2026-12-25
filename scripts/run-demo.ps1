$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
$started = @()
$exitCode = 0

function Get-FreePort {
    $l = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
    $l.Start()
    $port = ($l.LocalEndpoint).Port
    $l.Stop()
    return $port
}

function Test-Port([int]$port) {
    $c = New-Object System.Net.Sockets.TcpClient
    try {
        $ar = $c.BeginConnect("127.0.0.1", $port, $null, $null)
        if (-not $ar.AsyncWaitHandle.WaitOne(500)) { return $false }
        $c.EndConnect($ar)
        return $true
    } catch {
        return $false
    } finally {
        $c.Close()
    }
}

function Wait-Port([int]$port, [int]$seconds) {
    $end = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $end) {
        if (Test-Port $port) { return $true }
        Start-Sleep -Milliseconds 200
    }
    return $false
}

function Start-Java([string[]]$jvmArgs) {
    # The real java.exe from java.home, not the java on PATH, so the process we stop is the process that serves.
    $p = Start-Process -FilePath $script:javaExe -ArgumentList $jvmArgs -PassThru -NoNewWindow
    $script:started += $p
    return $p
}

try {
    & "$PSScriptRoot\compile.ps1"

    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $settings = & java -XshowSettings:properties -version 2>&1
    $ErrorActionPreference = $previousPreference
    $homeLine = @($settings | Where-Object { "$_" -match "java\.home = " })[0]
    if (-not $homeLine) { throw "could not read java.home from java -XshowSettings" }
    $javaHome = ("$homeLine" -split "=", 2)[1].Trim()
    $script:javaExe = Join-Path $javaHome "bin\java.exe"
    if (-not (Test-Path $script:javaExe)) {
        throw "java.exe not found at $($script:javaExe)"
    }
    Write-Host "[run-demo.ps1] Using $($script:javaExe)"

    $proxyPort = 8080
    if (Test-Port $proxyPort) {
        $proxyPort = Get-FreePort
        Write-Host "[run-demo.ps1] Port 8080 is in use; using free port $proxyPort for the proxy."
    }

    Write-Host "[run-demo.ps1] Starting BackendNode 9001, 9002, 9003..."
    $b = @{}
    foreach ($port in 9001, 9002, 9003) {
        $b[$port] = Start-Java @("-cp", "out", "com.sluice.proxy.backend.BackendNode", "$port")
        if (-not (Wait-Port $port 10)) { throw "backend on $port did not start" }
        Write-Host "[run-demo.ps1]   backend-$port pid $($b[$port].Id) listening"
    }

    Write-Host "[run-demo.ps1] Starting ReverseProxyServer on port $proxyPort (trusted X-Client-ID for the demo)..."
    $proxy = Start-Java @("-Dsluice.port=$proxyPort", "-Dsluice.trustClientId=true", "-cp", "out", "com.sluice.proxy.core.ReverseProxyServer")
    if (-not (Wait-Port $proxyPort 10)) { throw "proxy did not start" }

    Write-Host "[run-demo.ps1] Running Scenarios 1, 2 and 3..."
    & $script:javaExe "-Dsluice.port=$proxyPort" -cp out com.sluice.proxy.test.TrafficSimulator 1 2 3
    if ($LASTEXITCODE -ne 0) { throw "scenarios 1-3 did not meet their expectations (exit $LASTEXITCODE)" }

    Write-Host "`n[run-demo.ps1] Stopping backend-9002 (pid $($b[9002].Id)) to simulate a crash..."
    Stop-Process -Id $b[9002].Id -Force
    $b[9002].WaitForExit()
    Start-Sleep -Milliseconds 300
    if (Test-Port 9002) {
        throw "port 9002 still accepts connections after its process was stopped"
    }
    Write-Host "[run-demo.ps1] Proof: port 9002 refuses connections now."

    Write-Host "[run-demo.ps1] Running Scenario 4 (Failover)..."
    & $script:javaExe "-Dsluice.port=$proxyPort" -cp out com.sluice.proxy.test.TrafficSimulator 4
    if ($LASTEXITCODE -ne 0) { throw "scenario 4 did not meet its expectations (exit $LASTEXITCODE)" }

    Write-Host "`n[run-demo.ps1] All 4 scenarios completed and met their expectations."
}
catch {
    Write-Host "[run-demo.ps1] FAILED: $($_.Exception.Message)"
    $exitCode = 1
}
finally {
    Write-Host "[run-demo.ps1] Stopping the processes this script started..."
    foreach ($p in $started) {
        if ($p -and -not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
    Pop-Location
}
exit $exitCode
