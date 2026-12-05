# Submits all Flink streaming jobs. Safe to re-run: the Postgres sinks are idempotent.
# Note: clear the lake buckets first if you re-submit the lake job (see docs/RUNBOOK.md).
# Usage: powershell -ExecutionPolicy Bypass -File scripts\submit_all_jobs.ps1
$jobs = @(
    "events_to_postgres.py",
    "match_window_to_postgres.py",
    "match_meta_to_postgres.py",
    "events_to_lake.py"
)
foreach ($j in $jobs) {
    Write-Host "==> submitting $j"
    docker exec flink-jobmanager flink run -d -py "/opt/flink/jobs/$j" 2>&1 | Select-String -Pattern "JobID|Exception|Error"
}
Write-Host "Done. Check status at http://localhost:8081"
