$ErrorActionPreference = "Stop"

$es = "http://localhost:9200"

$datasetId = (Get-FileHash `
    "dataset/campaign_events_demo.jsonl" `
    -Algorithm SHA256).Hash.ToLower()

# Retrieve all windows using search_after pagination
function Get-Windows {
    param(
        [string]$Index,
        [string]$Source
    )

    $after = $null
    $retrieved = 0
    $expected = $null

    do {
        $query = @{
            size = 2000
            track_total_hits = $true
            query = @{
                bool = @{
                    filter = @(
                        @{ term = @{ dataset_id = $datasetId } }
                        @{ term = @{ source = $Source } }
                    )
                }
            }
            sort = @(
                @{ campaign = "asc" }
                @{ window_start_seconds = "asc" }
                @{ window_end_seconds = "asc" }
            )
        }

        if ($null -ne $after) {
            $query["search_after"] = $after
        }

        $response = Invoke-RestMethod `
            -Method Post `
            -Uri "$es/$Index/_search" `
            -ContentType "application/json" `
            -Body ($query | ConvertTo-Json -Depth 20)

        if ($response.timed_out -or
            $response._shards.failed -gt 0) {
            throw "Search failed: $Index"
        }

        $expected = $response.hits.total.value
        $hits = @($response.hits.hits)

        foreach ($hit in $hits) {
            $hit._source
        }

        $retrieved += $hits.Count

        if ($hits.Count -gt 0) {
            $after = $hits[-1].sort
        }

        Write-Host "$Index | Retrieved: $retrieved"

    } while ($hits.Count -gt 0)

    if ($retrieved -ne $expected) {
        throw "Incomplete results: $Index"
    }
}

# Generate a composite window identity
function Get-WindowKey {
    param($Doc)

    return "$($Doc.campaign)|$($Doc.window_start_seconds)|$($Doc.window_end_seconds)"
}

# Load batch and streaming windows
$timer = [System.Diagnostics.Stopwatch]::StartNew()

$batch = @(Get-Windows `
    -Index "campaigniq-batch-windows" `
    -Source "batch_reference")

$stream = @(Get-Windows `
    -Index "campaigniq-streaming-metrics" `
    -Source "streaming")

# Build the batch window lookup
$batchMap = @{}

foreach ($doc in $batch) {
    $key = Get-WindowKey $doc

    if ($batchMap.ContainsKey($key)) {
        throw "Duplicate batch window: $key"
    }

    $batchMap[$key] = $doc
}

# Compare exact window metrics
$matched = 0
$missing = 0
$unexpected = 0
$mismatches = 0
$seen = @{}
$tolerance = 0.00000001

foreach ($doc in $stream) {
    $key = Get-WindowKey $doc

    if ($seen.ContainsKey($key)) {
        throw "Duplicate streaming window: $key"
    }

    $seen[$key] = $true

    if (-not $batchMap.ContainsKey($key)) {
        $unexpected++
        continue
    }

    $reference = $batchMap[$key]

    $valid = (
        $doc.impressions -eq $reference.impressions -and
        $doc.clicks -eq $reference.clicks -and
        $doc.conversions -eq $reference.conversions -and
        [math]::Abs(
            $doc.total_cost - $reference.total_cost
        ) -le $tolerance
    )

    if ($valid) {
        $matched++
    } else {
        $mismatches++

        if ($mismatches -le 10) {
            Write-Host "Mismatch: $key" -ForegroundColor Red
        }
    }
}

foreach ($key in $batchMap.Keys) {
    if (-not $seen.ContainsKey($key)) {
        $missing++
    }
}

$timer.Stop()

# Display validation results
Write-Host "`n=== Batch vs Streaming Validation ==="
Write-Host "Batch windows: $($batch.Count)"
Write-Host "Streaming windows: $($stream.Count)"
Write-Host "Matched windows: $matched"
Write-Host "Missing windows: $missing"
Write-Host "Unexpected windows: $unexpected"
Write-Host "Metric mismatches: $mismatches"
Write-Host "Duration: $($timer.Elapsed.TotalSeconds) seconds"

if ($missing -gt 0 -or
    $unexpected -gt 0 -or
    $mismatches -gt 0 -or
    $matched -ne 64024) {

    throw "Window validation failed"
}

Write-Host "All window metrics matched." `
    -ForegroundColor Green


# Initialize HLL accuracy statistics
$exactMatches = 0
$overestimated = 0
$underestimated = 0
$zeroExact = 0
$invalidZero = 0
$nonZeroWindows = 0
$totalAbsoluteError = 0.0
$totalRelativeError = 0.0
$maxAbsoluteError = 0.0
$maxRelativeError = 0.0
$withinFivePercent = 0

# Compare exact and approximate unique users
foreach ($doc in $stream) {

    $key = Get-WindowKey $doc
    $reference = $batchMap[$key]

    $exact = [long]$reference.unique_impression_users
    $approx = [long]$doc.unique_impression_users

    $absoluteError = [math]::Abs($approx - $exact)

    $totalAbsoluteError += $absoluteError

    if ($absoluteError -gt $maxAbsoluteError) {
        $maxAbsoluteError = $absoluteError
    }

    if ($approx -eq $exact) {
        $exactMatches++
    } elseif ($approx -gt $exact) {
        $overestimated++
    } else {
        $underestimated++
    }

    if ($exact -eq 0) {
        $zeroExact++

        if ($approx -ne 0) {
            $invalidZero++
        }

        continue
    }

    $nonZeroWindows++

    $relativeError = 100.0 * $absoluteError / $exact

    $totalRelativeError += $relativeError

    if ($relativeError -gt $maxRelativeError) {
        $maxRelativeError = $relativeError
    }

    if ($relativeError -le 5.0) {
        $withinFivePercent++
    }
}

# Calculate aggregate error statistics
$mae = $totalAbsoluteError / $stream.Count
$mre = $totalRelativeError / $nonZeroWindows

$exactMatchRate = 100.0 * $exactMatches / $stream.Count

$withinFivePercentRate = 100.0 *
    $withinFivePercent / $nonZeroWindows

# Display HLL accuracy results
Write-Host "`n=== Spark HLL Accuracy Validation ==="

Write-Host "Total windows: $($stream.Count)"
Write-Host "Exact matches: $exactMatches"
Write-Host "Overestimated windows: $overestimated"
Write-Host "Underestimated windows: $underestimated"
Write-Host "Zero-user windows: $zeroExact"
Write-Host "Invalid zero-user estimates: $invalidZero"
Write-Host "Non-zero windows: $nonZeroWindows"

Write-Host "Exact match rate: $exactMatchRate %"
Write-Host "Mean absolute error: $mae"
Write-Host "Mean relative error: $mre %"
Write-Host "Maximum absolute error: $maxAbsoluteError"
Write-Host "Maximum relative error: $maxRelativeError %"
Write-Host "Windows within 5% error: $withinFivePercent"
Write-Host "Within 5% error rate: $withinFivePercentRate %"

if ($invalidZero -gt 0) {
    throw "Invalid zero-user HLL estimates"
}

Write-Host "HLL accuracy analysis completed." `
    -ForegroundColor Green