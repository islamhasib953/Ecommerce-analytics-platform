# Run DBT with environment variables loaded
# Usage: .\run-dbt.ps1

$env:SNOWFLAKE_ACCOUNT = "nm06988.me-central-1.aws"
$env:SNOWFLAKE_USER = "ISLAM"
$env:SNOWFLAKE_PASSWORD = "B9AvLRb93y8RUpi"
$env:SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"
$env:SNOWFLAKE_DATABASE = "ECOMMERCE_DB"
$env:SNOWFLAKE_SCHEMA = "RAW_DATA"
$env:SNOWFLAKE_ROLE = "ACCOUNTADMIN"

Write-Host "============================================" -ForegroundColor Cyan
Write-Host "📊 Running DBT Models" -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan
Write-Host ""

# Ensure we're in the dbt directory
if (-Not (Test-Path "dbt_project.yml")) {
    if (Test-Path "..\dbt\dbt_project.yml") {
        Set-Location ..\dbt
    } elseif (Test-Path "dbt\dbt_project.yml") {
        Set-Location dbt
    } else {
        Write-Host "❌ Error: Cannot find dbt directory!" -ForegroundColor Red
        exit 1
    }
}

# Check DBT setup
Write-Host "🔍 Step 1: Checking DBT setup..." -ForegroundColor Yellow
& C:/learn/E-commerce_Data/.venv/Scripts/dbt.exe debug --profiles-dir .

if ($LASTEXITCODE -ne 0) {
    Write-Host ""
    Write-Host "❌ DBT setup check failed!" -ForegroundColor Red
    Write-Host "Please fix the errors above and try again." -ForegroundColor Yellow
    exit 1
}

Write-Host ""
Write-Host "✅ DBT setup OK" -ForegroundColor Green
Write-Host ""

# Run staging models
Write-Host "📊 Step 2: Running staging models..." -ForegroundColor Yellow
& C:/learn/E-commerce_Data/.venv/Scripts/dbt.exe run --profiles-dir . --select staging.*

if ($LASTEXITCODE -ne 0) {
    Write-Host "⚠️  Staging models had errors!" -ForegroundColor Yellow
} else {
    Write-Host "✅ Staging models completed" -ForegroundColor Green
}

Write-Host ""

# Run marts models
Write-Host "📊 Step 3: Running marts models..." -ForegroundColor Yellow
& C:/learn/E-commerce_Data/.venv/Scripts/dbt.exe run --profiles-dir . --select marts.*

if ($LASTEXITCODE -ne 0) {
    Write-Host "⚠️  Marts models had errors!" -ForegroundColor Yellow
} else {
    Write-Host "✅ Marts models completed" -ForegroundColor Green
}

Write-Host ""
Write-Host "============================================" -ForegroundColor Green
Write-Host "✅ DBT Run Complete!" -ForegroundColor Green
Write-Host "============================================" -ForegroundColor Green
Write-Host ""
Write-Host "📊 To test models:" -ForegroundColor Cyan
Write-Host "   dbt test --profiles-dir ." -ForegroundColor White
Write-Host ""
Write-Host "📚 To generate docs:" -ForegroundColor Cyan
Write-Host "   dbt docs generate --profiles-dir ." -ForegroundColor White
Write-Host "   dbt docs serve --profiles-dir ." -ForegroundColor White
Write-Host ""
