# Windows PowerShell twin of submit_batch.sh: upload a PySpark script to the bucket and run it on Dataproc Serverless
# (runtime 2.3, us-central1, service account sec-fin-spark, Delta 3.2.1 jars from the bucket). Same settings as the
# bash version; use whichever matches your shell. Everything after the script name is passed to the script.
#
#   powershell -File code\submit_batch.ps1 gold_01_build_star_schema.py
#   powershell -File code\submit_batch.ps1 gold_01_build_star_schema.py --publish --confirm-scope=gold_v1
#
# Only one Spark batch fits the project's CPU quota: check `gcloud dataproc batches list --region=us-central1 --limit=3`
# first, and never start a batch between 4:00 and 5:00 AM Chicago (scheduled live jobs).
param([Parameter(Mandatory = $true, Position = 0)][string]$Script,
      [Parameter(ValueFromRemainingArguments = $true)][string[]]$ScriptArgs)
$ErrorActionPreference = 'Stop'
$Project = if ($env:PROJECT_ID) { $env:PROJECT_ID } else { 'sec-fin-lakehouse-g5' }
$Bucket = if ($env:BUCKET) { $env:BUCKET } else { 'sec-fin-lakehouse-g5-lake' }
$gcloud = (Get-Command gcloud.cmd -ErrorAction SilentlyContinue).Source
if (-not $gcloud) { $gcloud = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin\gcloud.cmd" }
$local = Join-Path $PSScriptRoot $Script
& $gcloud storage cp $local "gs://$Bucket/code/$Script"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$argv = @('dataproc', 'batches', 'submit', 'pyspark', "gs://$Bucket/code/$Script",
          '--region=us-central1', '--version=2.3', '--subnet=default',
          "--service-account=sec-fin-spark@$Project.iam.gserviceaccount.com",
          "--jars=gs://$Bucket/jars/delta-spark_2.12-3.2.1.jar,gs://$Bucket/jars/delta-storage-3.2.1.jar",
          '--properties=spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog',
          '--', "--bucket=$Bucket") + $ScriptArgs
& $gcloud @argv
exit $LASTEXITCODE
