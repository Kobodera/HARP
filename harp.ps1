# harp.ps1 — start/stop/status/restart for Harp (Home AI Routing Pool).
#
#   .\harp.ps1             # same as: status
#   .\harp.ps1 start       # launch detached; stdout+stderr append to harp.log
#   .\harp.ps1 stop        # hard kill (the proxy is stateless — in-flight drops)
#   .\harp.ps1 restart
#   .\harp.ps1 status      # process + per-backend health from /status
#
# If the execution policy blocks scripts:
#   pwsh -ExecutionPolicy Bypass -File harp.ps1 start
#
# Rollback: bin\harp-prev.exe + configs\harp-prev.yaml pair with
# the pre-pools-routing build; point -config at the prev yaml to use them.

param(
    [ValidateSet('start', 'stop', 'restart', 'status')]
    [string]$Action = 'status'
)

$ErrorActionPreference = 'Stop'
$root    = $PSScriptRoot
$exeRel  = 'bin\harp.exe'
$cfgRel  = 'configs\harp.yaml'
$log     = Join-Path $root 'harp.log'
$statusUrl = 'http://127.0.0.1:8787/status'

function Get-ProxyProcess {
    # Matches harp.exe only — rollback builds run under different
    # process names (harp-prev / harp-old).
    Get-Process harp -ErrorAction SilentlyContinue
}

function Start-Proxy {
    if (-not (Test-Path (Join-Path $root $exeRel))) {
        throw "missing $exeRel — build first: go build -o bin\harp.exe .\cmd\harp"
    }
    if (-not (Test-Path (Join-Path $root $cfgRel))) {
        throw "missing $cfgRel"
    }
    if (Get-ProxyProcess) {
        Write-Host 'harp: already running'
        return
    }
    # cmd /c merges stdout+stderr into one appended log; the hidden window
    # keeps the proxy detached from this console.
    Start-Process cmd.exe -WorkingDirectory $root -WindowStyle Hidden `
        -ArgumentList "/c $exeRel -config $cfgRel >> harp.log 2>&1"
    Start-Sleep -Milliseconds 800
    $p = Get-ProxyProcess
    if (-not $p) { throw "harp failed to start — see $log" }
    Write-Host ("harp: started (PID {0}); logging to {1}" -f $p.Id, $log)
}

function Stop-Proxy {
    $p = Get-ProxyProcess
    if (-not $p) {
        Write-Host 'harp: not running'
        return
    }
    # Hard kill on purpose: the exe handles Ctrl+C/SIGTERM gracefully, but a
    # hidden-window process can't reliably be signalled from a script, and
    # the proxy holds no state on disk (slots, affinity, circuits are all
    # in-memory). In-flight requests are dropped.
    $p | ForEach-Object { Stop-Process -Id $_.Id }
    Write-Host ("harp: stopped (PID {0})" -f (($p | ForEach-Object { $_.Id }) -join ', '))
}

function Show-Status {
    $p = Get-ProxyProcess
    if (-not $p) {
        Write-Host 'harp: not running'
        return
    }
    foreach ($proc in $p) {
        Write-Host ("harp: running (PID {0}, started {1})" -f $proc.Id, $proc.StartTime)
    }
    try {
        $s = Invoke-RestMethod $statusUrl -TimeoutSec 5
        foreach ($b in $s.backends) {
            Write-Host ("  {0,-22} {1,-9} inflight {2}/{3}  weight {4}  tps {5}" -f `
                $b.id, $b.state, $b.inflight, $b.capacity, $b.weight, ('{0:N1}' -f $b.avg_decode_tps))
        }
    } catch {
        Write-Host '  (/status unreachable — starting or wedged? check harp.log)'
    }
}

switch ($Action) {
    'start'   { Start-Proxy }
    'stop'    { Stop-Proxy }
    'restart' { Stop-Proxy; Start-Sleep -Milliseconds 500; Start-Proxy }
    'status'  { Show-Status }
}