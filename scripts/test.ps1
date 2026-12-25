param([string]$Filter = "")
$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    & "$PSScriptRoot\compile.ps1"

    if (Test-Path "out-test") {
        Remove-Item -Recurse -Force "out-test"
    }
    New-Item -ItemType Directory -Path "out-test" | Out-Null

    $tests = Get-ChildItem -Path "test" -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
    Write-Host "[test.ps1] Compiling $($tests.Count) test files..."
    & javac --release 17 -Xlint:all -Werror -cp out -d out-test $tests
    if ($LASTEXITCODE -ne 0) {
        throw "javac for tests failed with exit code $LASTEXITCODE"
    }

    $javaArgs = @("-cp", "out;out-test", "com.sluice.proxy.AllTests")
    if ($Filter -ne "") {
        $javaArgs += $Filter
    }
    Write-Host "[test.ps1] Running the suites..."
    & java @javaArgs
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        Write-Host "[test.ps1] FAILED (exit code $code)"
        exit $code
    }
    Write-Host "[test.ps1] All suites passed."
}
finally {
    Pop-Location
}
