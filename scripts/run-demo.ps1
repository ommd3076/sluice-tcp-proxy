$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot

$procs = @()
try {
    & "$PSScriptRoot\compile.ps1"

    Write-Host "[run-demo.ps1] Starting BackendNode 9001, 9002, 9003..."
    $b9001 = Start-Process -FilePath "java" -ArgumentList "-cp", "out", "com.sluice.proxy.backend.BackendNode", "9001" -PassThru -NoNewWindow
    $b9002 = Start-Process -FilePath "java" -ArgumentList "-cp", "out", "com.sluice.proxy.backend.BackendNode", "9002" -PassThru -NoNewWindow
    $b9003 = Start-Process -FilePath "java" -ArgumentList "-cp", "out", "com.sluice.proxy.backend.BackendNode", "9003" -PassThru -NoNewWindow
    $procs += $b9001, $b9002, $b9003

    $proxyPort = 8080
    $inUse = Get-NetTCPConnection -LocalPort $proxyPort -State Listen -ErrorAction SilentlyContinue
    if ($inUse) {
        $proxyPort = 8081
        Write-Host "[run-demo.ps1] Port 8080 is in use on this host; using port $proxyPort for demo."
    }

    Write-Host "[run-demo.ps1] Starting ReverseProxyServer on port $proxyPort..."
    $proxy = Start-Process -FilePath "java" -ArgumentList "-Dsluice.port=$proxyPort", "-cp", "out", "com.sluice.proxy.core.ReverseProxyServer" -PassThru -NoNewWindow
    $procs += $proxy

    Start-Sleep -Milliseconds 900

    Write-Host "[run-demo.ps1] Running Scenarios 1, 2, and 3..."
    & java "-Dsluice.port=$proxyPort" -cp out com.sluice.proxy.test.TrafficSimulator 1 2 3

    Write-Host "`n[run-demo.ps1] Stopping BackendNode 9002 to simulate mid-flight crash..."
    if ($b9002 -and !$b9002.HasExited) {
        Stop-Process -Id $b9002.Id -Force
        $b9002.WaitForExit()
    }
    Start-Sleep -Milliseconds 300

    Write-Host "[run-demo.ps1] Running Scenario 4 (Failover)..."
    & java "-Dsluice.port=$proxyPort" -cp out com.sluice.proxy.test.TrafficSimulator 4

    Write-Host "`n[run-demo.ps1] All 4 scenarios completed."
}
finally {
    Write-Host "[run-demo.ps1] Cleaning up spawned Java processes..."
    foreach ($p in $procs) {
        if ($p -and !$p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
    Pop-Location
}
