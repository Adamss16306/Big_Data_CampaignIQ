$ErrorActionPreference = "Stop"

# Locate query files
$queryPath = Join-Path $PSScriptRoot "../queries"

$files = Get-ChildItem $queryPath -Filter "*.http" |
    Sort-Object Name

$results = @()

# Execute all HTTP queries
foreach ($file in $files) {

    $content = Get-Content $file.FullName -Raw
    $blocks = $content -split '(?m)^\s*`?###\s*'

    foreach ($block in $blocks) {

        if ([string]::IsNullOrWhiteSpace($block)) {
            continue
        }

        $pattern = '(?ms)^\s*(?<name>[^\r\n]+)\r?\n\s*GET\s+(?<url>[^\r\n]+)\r?\n.*?(?<body>\{.*\})\s*$'

        if ($block -notmatch $pattern) {
            throw "Invalid query block in $($file.Name)"
        }

        $name = $Matches["name"].Trim()
        $url = $Matches["url"].Trim()
        $body = $Matches["body"]

        try {

            $response = Invoke-RestMethod `
                -Method Post `
                -Uri $url `
                -ContentType "application/json" `
                -Body $body

            if ($response.timed_out -or
                $response._shards.failed -gt 0) {

                throw "Search execution failed"
            }

            $results += [PSCustomObject]@{
                File   = $file.Name
                Query  = $name
                Status = "PASS"
                TookMs = $response.took
                Hits   = $response.hits.total.value
                Error  = ""
            }

            Write-Host "PASS: $name" -ForegroundColor Green

        } catch {

            $results += [PSCustomObject]@{
                File   = $file.Name
                Query  = $name
                Status = "FAIL"
                TookMs = $null
                Hits   = $null
                Error  = $_.Exception.Message
            }

            Write-Host "FAIL: $name" -ForegroundColor Red
        }
    }
}

# Summarize test results
$passed = @($results | Where-Object Status -eq "PASS")
$failed = @($results | Where-Object Status -eq "FAIL")

Write-Host "`n=== Query Test Results ==="

$results |
    Format-Table Query, Status, TookMs, Hits -AutoSize

Write-Host "Total queries: $($results.Count)"
Write-Host "Passed: $($passed.Count)"
Write-Host "Failed: $($failed.Count)"

if ($failed.Count -gt 0) {

    $failed | Format-List File, Query, Error

    throw "One or more query tests failed"
}

if ($results.Count -ne 41) {
    throw "Expected 41 queries"
}

Write-Host "`nAll 41 query execution tests passed." `
    -ForegroundColor Green