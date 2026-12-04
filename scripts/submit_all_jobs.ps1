# Submit semua job Flink streaming (aman dijalankan ulang: semua sink idempoten).
# Jalankan dari folder project:  powershell -ExecutionPolicy Bypass -File scripts\submit_all_jobs.ps1
$jobs = @(
    "events_to_postgres.py",
    "match_window_to_postgres.py",
    "match_meta_to_postgres.py",
    "events_to_lake.py"
)
foreach ($j in $jobs) {
    Write-Host "==> submit $j"
    docker exec flink-jobmanager flink run -d -py "/opt/flink/jobs/$j" 2>&1 | Select-String -Pattern "JobID|Exception|Error"
}
Write-Host "Selesai. Cek status di http://localhost:8081"
