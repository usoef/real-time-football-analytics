# Cancels Flink jobs by name through the REST API.
# 'flink cancel' fails in this image: the Hadoop jar bundles an old commons-cli.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\cancel_jobs.ps1 football-events-to-postgres football-match-window
param([Parameter(ValueFromRemainingArguments = $true)][string[]]$Names)

if (-not $Names) {
    Write-Host "Give at least one job name: football-events-to-postgres, football-match-window, football-match-meta, football-events-to-lake"
    exit 1
}
$jobs = (Invoke-RestMethod -Uri "http://localhost:8081/jobs/overview").jobs
foreach ($n in $Names) {
    $found = $jobs | Where-Object { $_.name -eq $n -and $_.state -eq "RUNNING" }
    if (-not $found) { Write-Host "No RUNNING job named '$n'"; continue }
    foreach ($j in $found) {
        Invoke-RestMethod -Method Patch -Uri "http://localhost:8081/jobs/$($j.jid)?mode=cancel" | Out-Null
        Write-Host "Cancelled: $n ($($j.jid))"
    }
}
