<#
.SYNOPSIS
  Runs four failure drills against the reliable consumer and prints a pass/fail table.

.DESCRIPTION
  Needs `docker compose up -d` first (RabbitMQ and SQL Server healthy). The script builds the solution,
  applies sql/001_inbox.sql, and then for each drill starts from a clean state (queues purged, tables
  truncated), starts the consumer itself as a host process (keeping its process id), and checks the result
  in SQL Server, in RabbitMQ and in the consumer's JSON log.

    a. crash:          kill the consumer while a slow message is in flight, restart it, count redeliveries
    b. duplicates:     publish one message id 5 times; then crash after the commit and before the ack
    c. poison:         a message that always fails goes through 3 retries and lands in the parking lot
    d. broker restart: restart the RabbitMQ container while messages are in flight and being published

  Writes everything it prints to evidence/drill-output.txt. Tested in Windows PowerShell 5.1; written to run in PowerShell 7 too (untested).
#>
[CmdletBinding()]
param(
    [switch]$SkipBuild
)

$ErrorActionPreference = 'Continue'
$root = $PSScriptRoot
$logDir = Join-Path $root 'logs'
$outputFile = Join-Path $root 'evidence\drill-output.txt'
$consumerDll = Join-Path $root 'src\Reliable.Consumer\bin\Release\net10.0\Reliable.Consumer.dll'
$producerDll = Join-Path $root 'src\Reliable.Producer\bin\Release\net10.0\Reliable.Producer.dll'
$labTiers = '2,4,6'
$sqlPassword = 'Reliable_Dev_Pass1'
$output = New-Object System.Collections.Generic.List[string]
$results = New-Object System.Collections.Generic.List[object]
$scriptStarted = Get-Date

# ---------------------------------------------------------------- helpers

function Say([string]$Text = '') {
    Write-Host $Text
    $output.Add($Text)
}

function Invoke-Sql([string]$Query) {
    $lines = & docker compose -f (Join-Path $root 'docker-compose.yml') exec -T sql /opt/mssql-tools18/bin/sqlcmd `
        -C -S localhost -U sa -P $sqlPassword -d reliable -h -1 -W -b -Q "SET NOCOUNT ON; $Query" 2>&1
    if ($LASTEXITCODE -ne 0) { throw "SQL failed: $Query`n$($lines -join "`n")" }
    @($lines | ForEach-Object { "$_".Trim() } | Where-Object { $_ -ne '' })
}

function Get-SqlNumber([string]$Query) { [int](@(Invoke-Sql $Query)[0]) }

function Invoke-Rabbitmqctl {
    & docker compose -f (Join-Path $root 'docker-compose.yml') exec -T rabbitmq rabbitmqctl @args 2>&1
}

# Queue name -> @{ Ready; Unacked }, read straight from the broker (no management-stats delay).
function Get-Queues {
    $map = @{}
    $lines = Invoke-Rabbitmqctl list_queues name messages_ready messages_unacknowledged -q --no-table-headers
    foreach ($line in $lines) {
        $parts = "$line" -split '\s+'
        if ($parts.Count -ge 3 -and $parts[0] -like 'reliable.*') {
            $map[$parts[0]] = @{ Ready = [int]$parts[1]; Unacked = [int]$parts[2] }
        }
    }
    $map
}

function Get-QueueTotal {
    $total = 0
    foreach ($q in (Get-Queues).Values) { $total += $q.Ready + $q.Unacked }
    $total
}

function Clear-State {
    foreach ($name in (Get-Queues).Keys) { Invoke-Rabbitmqctl purge_queue $name -q | Out-Null }
    Invoke-Sql 'TRUNCATE TABLE dbo.inbox; TRUNCATE TABLE dbo.order_lines;' | Out-Null
}

function Wait-Until([string]$What, [scriptblock]$Condition, [int]$TimeoutSeconds = 60) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (& $Condition) { return $true }
        Start-Sleep -Milliseconds 500
    }
    Say "  timed out after $TimeoutSeconds s waiting for: $What"
    $false
}

# Starts the consumer as a host process with extra environment variables; returns the process.
function Start-Consumer([string]$Name, [hashtable]$Environment = @{}) {
    $saved = @{}
    foreach ($key in $Environment.Keys) {
        $saved[$key] = [Environment]::GetEnvironmentVariable($key)
        [Environment]::SetEnvironmentVariable($key, $Environment[$key])
    }
    try {
        $process = Start-Process -FilePath 'dotnet' -ArgumentList "`"$consumerDll`"" -PassThru -NoNewWindow `
            -RedirectStandardOutput (Join-Path $logDir "$Name.log") -RedirectStandardError (Join-Path $logDir "$Name.err")
    } finally {
        foreach ($key in $saved.Keys) { [Environment]::SetEnvironmentVariable($key, $saved[$key]) }
    }
    if (-not (Wait-Until "consumer $Name started" { @(Read-Log $Name | Where-Object event -eq 'consumer-started').Count -gt 0 } 30)) {
        throw "Consumer $Name did not start; see logs\$Name.err"
    }
    $process
}

function Stop-Consumer($Process) {
    if ($Process -and -not $Process.HasExited) { Stop-Process -Id $Process.Id -Force; $Process.WaitForExit(10000) | Out-Null }
}

# Reads a consumer log while the consumer may still be writing it.
function Read-Log([string]$Name) {
    $path = Join-Path $logDir "$Name.log"
    if (-not (Test-Path $path)) { return @() }
    $stream = [System.IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try {
        $reader = New-Object System.IO.StreamReader($stream)
        $text = $reader.ReadToEnd()
    } finally { $stream.Dispose() }
    @($text -split "`r?`n" | Where-Object { $_.StartsWith('{') } | ForEach-Object { $_ | ConvertFrom-Json })
}

function Count-Events($Entries, [string]$Event, [string]$MessageId = $null) {
    @($Entries | Where-Object { $_.event -eq $Event -and (-not $MessageId -or $_.messageId -eq $MessageId) }).Count
}

function Invoke-Producer([string[]]$Arguments) {
    $lines = & dotnet $producerDll @Arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw "Producer failed: $($lines -join "`n")" }
    @($lines | Where-Object { "$_".Contains('"confirmed"') }).Count
}

function Add-Result([string]$Drill, [bool]$Pass, $Entries, [string]$Note) {
    $results.Add([pscustomobject]@{
        Drill            = $Drill
        Result           = if ($Pass) { 'PASS' } else { 'FAIL' }
        Processed        = Count-Events $Entries 'processed'
        DuplicateSkipped = Count-Events $Entries 'duplicate-skipped'
        Retried          = Count-Events $Entries 'retry-scheduled'
        Parked           = Count-Events $Entries 'parked'
        Note             = $Note
    })
    Say "  result: $(if ($Pass) { 'PASS' } else { 'FAIL' })"
    Say
}

function Check([string]$Label, $Actual, $Expected) {
    $ok = "$Actual" -eq "$Expected"
    Say ("  {0,-58} {1,6}  (expected {2}) {3}" -f $Label, $Actual, $Expected, $(if ($ok) { 'ok' } else { 'MISMATCH' }))
    $ok
}

# Reads the first message of a queue through the management API and puts it back (ack_requeue_true).
function Get-QueueHead([string]$Queue) {
    Add-Type -AssemblyName System.Net.Http
    $client = New-Object System.Net.Http.HttpClient
    try {
        $auth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('dev:dev'))
        $client.DefaultRequestHeaders.Authorization = New-Object System.Net.Http.Headers.AuthenticationHeaderValue('Basic', $auth)
        $content = New-Object System.Net.Http.StringContent('{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}', [Text.Encoding]::UTF8, 'application/json')
        $response = $client.PostAsync("http://localhost:15672/api/queues/%2F/$Queue/get", $content).Result
        $body = $response.Content.ReadAsStringAsync().Result
        if (-not $response.IsSuccessStatusCode) { throw "management API $([int]$response.StatusCode): $body" }
        @($body | ConvertFrom-Json)[0]
    } finally { $client.Dispose() }
}

# ---------------------------------------------------------------- set-up

New-Item -ItemType Directory -Force $logDir | Out-Null
Get-ChildItem $logDir -Filter '*.log' -ErrorAction SilentlyContinue | Remove-Item -Force
Get-ChildItem $logDir -Filter '*.err' -ErrorAction SilentlyContinue | Remove-Item -Force

Say "drill.ps1 run started $($scriptStarted.ToUniversalTime().ToString('yyyy-MM-dd HH:mm:ss')) UTC"

if (-not $SkipBuild) {
    & dotnet build (Join-Path $root 'RabbitmqReliableConsumer.slnx') -c Release -nologo -v q | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Build failed.' }
}

$applied = & docker compose -f (Join-Path $root 'docker-compose.yml') exec -T sql /opt/mssql-tools18/bin/sqlcmd `
    -C -S localhost -U sa -P $sqlPassword -b -i /sql/001_inbox.sql 2>&1
if ($LASTEXITCODE -ne 0) { throw "Applying sql/001_inbox.sql failed: $applied" }

$rabbitVersion = (Invoke-Rabbitmqctl version | Select-Object -Last 1)
$sqlVersion = @(Invoke-Sql "SELECT CAST(SERVERPROPERTY('ProductVersion') AS varchar(20)) + ' ' + CAST(SERVERPROPERTY('Edition') AS varchar(60))")[0]
Say "RabbitMQ $rabbitVersion; SQL Server $sqlVersion; RabbitMQ.Client 7.3.0; prefetch 5"
Say

# ---------------------------------------------------------------- drill a: consumer crash

Say '(a) crash: kill the consumer while a slow message is in flight'
Clear-State
$consumer = Start-Consumer 'a1-before-kill'
Invoke-Producer @('--count', '1', '--kind', 'slow', '--slow-ms', '15000', '--prefix', 'crash-slow') | Out-Null
Invoke-Producer @('--count', '4', '--kind', 'normal', '--prefix', 'crash') | Out-Null
Say '  published 1 slow message (15 s in the handler) and 4 normal messages behind it'
Wait-Until 'slow message received' { (Count-Events (Read-Log 'a1-before-kill') 'received' 'crash-slow-001') -gt 0 } | Out-Null
Start-Sleep -Seconds 2
Stop-Consumer $consumer
Say "  killed consumer process $($consumer.Id) with Stop-Process -Force while crash-slow-001 was in its handler"
$beforeKill = Read-Log 'a1-before-kill'
$queuedAfterKill = 0
Wait-Until 'messages back in the queue' { $script:queuedAfterKill = (Get-Queues)['reliable.work'].Ready; $script:queuedAfterKill -eq 5 } 15 | Out-Null
$okA = Check 'effect rows right after the kill (transaction rolled back)' (Get-SqlNumber 'SELECT COUNT(*) FROM dbo.order_lines') 0
$okA = (Check 'messages ready in reliable.work after the kill' $queuedAfterKill 5) -and $okA

$consumer = Start-Consumer 'a2-after-restart'
Wait-Until 'all 5 effects' { (Get-SqlNumber 'SELECT COUNT(*) FROM dbo.order_lines') -ge 5 -and (Get-QueueTotal) -eq 0 } 60 | Out-Null
Start-Sleep -Seconds 1
Stop-Consumer $consumer
$entriesA = Read-Log 'a2-after-restart'
$redelivered = @($entriesA | Where-Object { $_.event -eq 'received' -and $_.redelivered }).Count
$okA = (Check 'effect rows (order_lines)' (Get-SqlNumber 'SELECT COUNT(*) FROM dbo.order_lines') 5) -and $okA
$okA = (Check 'distinct message ids in order_lines' (Get-SqlNumber 'SELECT COUNT(DISTINCT message_id) FROM dbo.order_lines') 5) -and $okA
$okA = (Check 'inbox rows' (Get-SqlNumber 'SELECT COUNT(*) FROM dbo.inbox') 5) -and $okA
$okA = (Check 'messages left in any queue' (Get-QueueTotal) 0) -and $okA
$okA = (Check 'deliveries flagged redelivered after the restart' $redelivered 5) -and $okA
Add-Result 'a crash' $okA $entriesA "redelivered $redelivered, lost 0"

# ---------------------------------------------------------------- drill b: duplicates and the duplicate window

Say '(b) duplicates: one message id published 5 times, then a crash between commit and ack'
Clear-State
$consumer = Start-Consumer 'b1-duplicates'
Invoke-Producer @('--count', '5', '--kind', 'normal', '--id', 'dup-001') | Out-Null
Say '  published message id dup-001 five times (5 confirms)'
Wait-Until 'all 5 copies handled' {
    $e = Read-Log 'b1-duplicates'
    ((Count-Events $e 'processed' 'dup-001') + (Count-Events $e 'duplicate-skipped' 'dup-001')) -ge 5
} | Out-Null
Stop-Consumer $consumer
$entriesB1 = Read-Log 'b1-duplicates'
$okB = Check 'effect rows for dup-001' (Get-SqlNumber "SELECT COUNT(*) FROM dbo.order_lines WHERE message_id = 'dup-001'") 1
$okB = (Check 'duplicate-skipped log lines for dup-001' (Count-Events $entriesB1 'duplicate-skipped' 'dup-001') 4) -and $okB

Say '  step 5: consumer started with FAULT_CRASH_AFTER_COMMIT=1'
$consumer = Start-Consumer 'b2-crash-after-commit' @{ FAULT_CRASH_AFTER_COMMIT = '1' }
Invoke-Producer @('--count', '1', '--kind', 'normal', '--id', 'window-001') | Out-Null
Wait-Until 'consumer to crash after the commit' { $consumer.HasExited } 30 | Out-Null
$okB = (Check 'consumer exited by itself after committing window-001' $consumer.HasExited 'True') -and $okB
$okB = (Check 'effect rows for window-001 (committed, not acked)' (Get-SqlNumber "SELECT COUNT(*) FROM dbo.order_lines WHERE message_id = 'window-001'") 1) -and $okB
$readyAfterCrash = 0
Wait-Until 'window-001 back in the queue' { $script:readyAfterCrash = (Get-Queues)['reliable.work'].Ready; $script:readyAfterCrash -eq 1 } 15 | Out-Null
$okB = (Check 'window-001 back in reliable.work (ack never sent)' $readyAfterCrash 1) -and $okB

$consumer = Start-Consumer 'b3-after-crash'
Wait-Until 'redelivered window-001 handled' { (Count-Events (Read-Log 'b3-after-crash') 'duplicate-skipped' 'window-001') -ge 1 } | Out-Null
Stop-Consumer $consumer
$entriesB3 = Read-Log 'b3-after-crash'
$okB = (Check 'window-001 redelivery counted as duplicate-skipped' (Count-Events $entriesB3 'duplicate-skipped' 'window-001') 1) -and $okB
$okB = (Check 'effect rows for window-001 after the redelivery' (Get-SqlNumber "SELECT COUNT(*) FROM dbo.order_lines WHERE message_id = 'window-001'") 1) -and $okB
$okB = (Check 'messages left in any queue' (Get-QueueTotal) 0) -and $okB
$entriesB = @($entriesB1) + @(Read-Log 'b2-crash-after-commit') + @($entriesB3)
Add-Result 'b duplicates' $okB $entriesB 'window-001 committed by the killed run, then skipped'

# ---------------------------------------------------------------- drill c: poison message

Say "(c) poison: lab tiers $labTiers s; defaults 5,30,300 s"
Clear-State
$drillCStarted = Get-Date
$consumer = Start-Consumer 'c1-poison' @{ RETRY_TIERS_SECONDS = $labTiers }
Invoke-Producer @('--count', '1', '--kind', 'poison', '--prefix', 'poison') | Out-Null
Invoke-Producer @('--count', '1', '--kind', 'fail-once', '--prefix', 'failonce') | Out-Null
Say '  published poison-001 (always fails) and failonce-001 (fails on its first delivery only)'
Wait-Until 'poison-001 parked and failonce-001 processed' {
    $e = Read-Log 'c1-poison'
    (Count-Events $e 'parked' 'poison-001') -ge 1 -and (Count-Events $e 'processed' 'failonce-001') -ge 1
} 90 | Out-Null
Stop-Consumer $consumer
$drillCSeconds = [math]::Round(((Get-Date) - $drillCStarted).TotalSeconds, 1)
$entriesC = Read-Log 'c1-poison'
$okC = Check 'deliveries of poison-001' (Count-Events $entriesC 'received' 'poison-001') 4
$okC = (Check 'retries scheduled for poison-001' (Count-Events $entriesC 'retry-scheduled' 'poison-001') 3) -and $okC
$okC = (Check 'messages in reliable.parking-lot' (Get-Queues)['reliable.parking-lot'].Ready 1) -and $okC
$okC = (Check 'effect rows for poison-001' (Get-SqlNumber "SELECT COUNT(*) FROM dbo.order_lines WHERE message_id = 'poison-001'") 0) -and $okC
$okC = (Check 'retries scheduled for failonce-001' (Count-Events $entriesC 'retry-scheduled' 'failonce-001') 1) -and $okC
$okC = (Check 'effect rows for failonce-001' (Get-SqlNumber "SELECT COUNT(*) FROM dbo.order_lines WHERE message_id = 'failonce-001'") 1) -and $okC
$retryDelays = @($entriesC | Where-Object { $_.event -eq 'retry-scheduled' -and $_.messageId -eq 'poison-001' } | ForEach-Object { $_.delaySeconds }) -join ','
Say "  poison-001 retry delays (s): $retryDelays"
try {
    $parked = Get-QueueHead 'reliable.parking-lot'
    $reason = $parked.properties.headers.'x-failure-reason'
    Say "  parked message id: $($parked.properties.message_id)"
    Say "  header x-failure-reason: $reason"
    Say "  header x-attempt: $($parked.properties.headers.'x-attempt')"
    $okC = (Check 'parked message carries x-failure-reason' ([bool]$reason) 'True') -and $okC
} catch {
    Say "  could not read the parked message through the management API: $_"
    $okC = $false
}
Say "  drill (c) took $drillCSeconds s"
Add-Result 'c poison' $okC $entriesC "parked after 4 deliveries; lab tiers $labTiers s"

# ---------------------------------------------------------------- drill d: broker restart

Say '(d) broker restart: restart the RabbitMQ container with messages in flight'
Clear-State
$consumer = Start-Consumer 'd1-broker-restart'
Invoke-Producer @('--count', '20', '--kind', 'slow', '--slow-ms', '500', '--prefix', 'restart-a') | Out-Null
Say '  published restart-a-001..020 (0.5 s each in the handler)'
$producerLog = Join-Path $logDir 'd-producer.log'
$producer = Start-Process -FilePath 'dotnet' -ArgumentList "`"$producerDll`" --count 20 --kind normal --prefix restart-b --interval-ms 400" `
    -PassThru -NoNewWindow -RedirectStandardOutput $producerLog -RedirectStandardError (Join-Path $logDir 'd-producer.err')
$null = $producer.Handle   # keeps the process handle, so ExitCode is available after it exits (Windows PowerShell 5.1)
Say '  producer publishing restart-b-001..020 in the background, one every 0.4 s'
Start-Sleep -Seconds 2
$effectBeforeRestart = Get-SqlNumber 'SELECT COUNT(*) FROM dbo.order_lines'
$restartStarted = Get-Date
& docker compose -f (Join-Path $root 'docker-compose.yml') restart rabbitmq 2>&1 | Out-Null
$restartSeconds = [math]::Round(((Get-Date) - $restartStarted).TotalSeconds, 1)
Say "  restarted the rabbitmq container (docker compose restart took $restartSeconds s); effect rows before the restart: $effectBeforeRestart"
Wait-Until 'broker accepting connections again' {
    & docker compose -f (Join-Path $root 'docker-compose.yml') exec -T rabbitmq rabbitmq-diagnostics -q check_port_connectivity 2>&1 | Out-Null
    $LASTEXITCODE -eq 0
} 60 | Out-Null
Wait-Until 'producer finished' { $producer.HasExited } 120 | Out-Null
Wait-Until 'all 40 effects and empty queues' {
    (Get-SqlNumber 'SELECT COUNT(DISTINCT message_id) FROM dbo.order_lines') -ge 40 -and (Get-QueueTotal) -eq 0
} 120 | Out-Null
Start-Sleep -Seconds 1
Stop-Consumer $consumer
$entriesD = Read-Log 'd1-broker-restart'
$producerEntries = @(Get-Content $producerLog | Where-Object { $_.StartsWith('{') } | ForEach-Object { $_ | ConvertFrom-Json })
$okD = Check 'producer exit code' $producer.ExitCode 0
$okD = (Check 'producer confirms' (Count-Events $producerEntries 'confirmed') 20) -and $okD
Say "  producer publish retries during the outage: $(Count-Events $producerEntries 'publish-retry')"
$okD = (Check 'consumer reconnected (connection-recovered log line)' ([bool](Count-Events $entriesD 'connection-recovered')) 'True') -and $okD
$okD = (Check 'distinct message ids in order_lines' (Get-SqlNumber 'SELECT COUNT(DISTINCT message_id) FROM dbo.order_lines') 40) -and $okD
$okD = (Check 'effect rows (no message applied twice)' (Get-SqlNumber 'SELECT COUNT(*) FROM dbo.order_lines') 40) -and $okD
$okD = (Check 'inbox rows' (Get-SqlNumber 'SELECT COUNT(*) FROM dbo.inbox') 40) -and $okD
$okD = (Check 'messages left in any queue' (Get-QueueTotal) 0) -and $okD
Say "  acks lost when the channel closed: $(Count-Events $entriesD 'ack-failed'); redelivered deliveries: $(@($entriesD | Where-Object { $_.event -eq 'received' -and $_.redelivered }).Count)"
Add-Result 'd broker restart' $okD $entriesD "40 of 40 applied once; restart $restartSeconds s"

# ---------------------------------------------------------------- summary

$total = [math]::Round(((Get-Date) - $scriptStarted).TotalSeconds, 0)
Say 'Summary (counts from the consumer logs of each drill)'
Say ('{0,-17} {1,-6} {2,9} {3,17} {4,7} {5,6}  {6}' -f 'drill', 'result', 'processed', 'duplicate-skipped', 'retried', 'parked', 'note')
foreach ($r in $results) {
    Say ('{0,-17} {1,-6} {2,9} {3,17} {4,7} {5,6}  {6}' -f $r.Drill, $r.Result, $r.Processed, $r.DuplicateSkipped, $r.Retried, $r.Parked, $r.Note)
}
Say
Say "lab tiers $labTiers s for drill (c); defaults 5,30,300 s. Whole run: $total s."

[System.IO.File]::WriteAllLines($outputFile, $output, (New-Object System.Text.UTF8Encoding($false)))
Write-Host "written to $outputFile"
if (@($results | Where-Object Result -ne 'PASS').Count -gt 0) { exit 1 }
exit 0
