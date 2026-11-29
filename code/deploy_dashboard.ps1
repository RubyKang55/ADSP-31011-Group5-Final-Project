# Deploy the Streamlit dashboard to Cloud Run (service sec-dashboard, us-central1). Windows twin of deploy_dashboard.sh.
#
#   powershell -File code\deploy_dashboard.ps1            # UChicago accounts only, through Identity-Aware Proxy (IAP)
#   powershell -File code\deploy_dashboard.ps1 -Public    # anyone with the link, no sign-in (not what the group chose)
# The group chose UChicago accounts only (Ruby and Ellena, 2026-11-28): the "Ask a question" page uses Snowflake credits.
# The project owner grants IAP access once (README section 7a): roles/run.invoker for the IAP service agent and
# roles/iap.httpsResourceAccessor for domain:uchicago.edu.
#
# What it does: stages app/, the pilot hand-check CSV, .streamlit/config.toml and a copy of the newest dashboard
# extract (gs://<bucket>/lakehouse/serving/app_v1) in a temp folder, then `gcloud run deploy --source` builds the image
# with Cloud Build (app/deploy/Dockerfile) and deploys it. At start-up the container downloads the newest extract
# (app/fetch_data.py) when its service account can read the bucket, otherwise it uses the copy baked in here.
# Runs as service account sec-dashboard, which has no project roles (only bucket read, granted by the project owner).
# Cost: scales to zero when idle (min instances 0); Cloud Build and Artifact Registry storage are small.
param([switch]$Public)
$ErrorActionPreference = 'Stop'
$Project = if ($env:PROJECT_ID) { $env:PROJECT_ID } else { 'sec-fin-lakehouse-g5' }
$Bucket = if ($env:BUCKET) { $env:BUCKET } else { 'sec-fin-lakehouse-g5-lake' }
$Region = 'us-central1'
$Service = 'sec-dashboard'
$SA = "sec-dashboard@$Project.iam.gserviceaccount.com"
$gcloud = (Get-Command gcloud.cmd -ErrorAction SilentlyContinue).Source
if (-not $gcloud) { $gcloud = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin\gcloud.cmd" }
$repo = Split-Path $PSScriptRoot -Parent

$stage = Join-Path ([IO.Path]::GetTempPath()) ("sec-dashboard-" + [guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Force "$stage\app\data", "$stage\docs", "$stage\.streamlit" | Out-Null
try {
    Copy-Item "$repo\app\*.py", "$repo\app\requirements.txt" "$stage\app\"
    Copy-Item -Recurse "$repo\app\views", "$repo\app\deploy" "$stage\app\"
    Copy-Item "$repo\app\deploy\Dockerfile" "$stage\Dockerfile"
    Copy-Item "$repo\docs\pilot_handcheck_*.csv" "$stage\docs\"
    Copy-Item "$repo\.streamlit\config.toml" "$stage\.streamlit\"
    Get-ChildItem -Recurse -Directory -Filter __pycache__ $stage | Remove-Item -Recurse -Force
    Set-Content -Encoding ascii "$stage\.gcloudignore" "__pycache__/`n*.pyc`n.gcloudignore"
    # Bake in a copy of the newest extract so the service works even before it can read the bucket.
    & $gcloud storage cp -r "gs://$Bucket/lakehouse/serving/app_v1" "$stage\app\data\"
    if ($LASTEXITCODE -ne 0) { throw 'could not copy the dashboard extract from the bucket' }
    Get-ChildItem -Recurse -Filter '_SUCCESS' "$stage\app\data" | Remove-Item -Force

    $auth = if ($Public) { @('--allow-unauthenticated', '--no-iap') } else { @('--no-allow-unauthenticated', '--iap') }
    & $gcloud run deploy $Service --project=$Project --region=$Region --source=$stage --service-account=$SA @auth `
        --memory=2Gi --cpu=1 --min-instances=0 --max-instances=2 --concurrency=20 --timeout=3600 `
        --session-affinity --cpu-boost --set-env-vars="SEC_DATA_BUCKET=$Bucket" --quiet
    if ($LASTEXITCODE -ne 0) { throw 'gcloud run deploy failed' }
    & $gcloud run services describe $Service --project=$Project --region=$Region --format='value(status.url)'
}
finally {
    Remove-Item -Recurse -Force $stage -ErrorAction SilentlyContinue
}
