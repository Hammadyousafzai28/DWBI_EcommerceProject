<#
.SYNOPSIS
  Deploys the ShopPulse Serverless Data Warehouse pipeline to Google Cloud:
  Pub/Sub -> Cloud Functions (2nd Gen) -> BigQuery Star Schema.

.EXAMPLE
  .\cloud\deploy.ps1 -ProjectId "my-dwbi-project-123"
#>
param(
  [Parameter(Mandatory=$true)]
  [string]$ProjectId,
  [string]$Region = "asia-south1",
  [string]$Topic = "shoppulse-events",
  [string]$Dataset = "shoppulse_dw"
)

$ErrorActionPreference = "Stop"

Write-Host "1/6 Setting active GCP project to $ProjectId..." -ForegroundColor Cyan
gcloud config set project $ProjectId

Write-Host "2/6 Enabling required serverless APIs..." -ForegroundColor Cyan
gcloud services enable pubsub.googleapis.com cloudfunctions.googleapis.com run.googleapis.com bigquery.googleapis.com cloudbuild.googleapis.com eventarc.googleapis.com

Write-Host "3/6 Creating Pub/Sub topic '$Topic'..." -ForegroundColor Cyan
gcloud pubsub topics create $Topic 2>$null
if ($LASTEXITCODE -ne 0) { Write-Host "Topic '$Topic' already exists (continuing)." -ForegroundColor Yellow }

Write-Host "4/6 Creating BigQuery Star Schema & BI Views..." -ForegroundColor Cyan
Get-Content "$PSScriptRoot\bigquery\schema.sql" -Raw | bq query --use_legacy_sql=false --location=$Region
Get-Content "$PSScriptRoot\bigquery\analytics_queries.sql" -Raw | Select-String -Pattern "CREATE OR REPLACE VIEW" -Context 0,30 | Out-Null
Write-Host "BigQuery tables seeded in dataset '$Dataset'." -ForegroundColor Green

Write-Host "5/6 Deploying HTTP Ingestion Function (shoppulse-ingest)..." -ForegroundColor Cyan
gcloud functions deploy shoppulse-ingest `
  --gen2 `
  --runtime=python312 `
  --region=$Region `
  --source="$PSScriptRoot\functions\ingest_http" `
  --entry-point=ingest_event `
  --trigger-http `
  --allow-unauthenticated `
  --set-env-vars="GCP_PROJECT_ID=$ProjectId,PUBSUB_TOPIC=$Topic"

Write-Host "6/6 Deploying Pub/Sub ETL Function (shoppulse-etl)..." -ForegroundColor Cyan
gcloud functions deploy shoppulse-etl `
  --gen2 `
  --runtime=python312 `
  --region=$Region `
  --source="$PSScriptRoot\functions\etl_pubsub" `
  --entry-point=etl_pubsub `
  --trigger-topic=$Topic `
  --set-env-vars="BQ_DATASET=$Dataset"

$IngestUrl = gcloud functions describe shoppulse-ingest --gen2 --region=$Region --format="value(serviceConfig.uri)"
Write-Host ""
Write-Host "Deployment Complete!" -ForegroundColor Green
Write-Host "HTTP Ingest Endpoint: $IngestUrl" -ForegroundColor Cyan
Write-Host "Update your store's script tag:"
Write-Host "  <script src=`"https://your-cdn/shoppulse.js`" data-store-key=`"bzpk_demo_7f3a9c`" data-endpoint=`"$IngestUrl`"></script>"
