mkdir lf-analytics-nrt-source-to-bronze-mysql-middleware

cd lf-analytics-nrt-source-to-bronze-mysql-middleware

mkdir src
mkdir src\domain
mkdir src\application
mkdir src\ports
mkdir src\adapters
mkdir src\adapters\dynamodb
mkdir src\adapters\s3
mkdir src\infrastructure
mkdir tests
mkdir tests\unit
mkdir tests\integration



$env:SOURCE="mysql"
$env:RAW_BUCKET="qa-lakehouse-raw-zone-992382450203"
$env:BRONZE_BUCKET="qa-lakehouse-bronze-zone-992382450203"
$env:ERROR_BUCKET="qa-lakehouse-error-zone-992382450203"
$env:MANIFEST_BUCKET="qa-lakehouse-bronze-manifest-zone-992382450203"
$env:TABLE_CONFIG_TABLE="pdp-analytics-nrt-table-config"
$env:SCHEMA_CONFIG_TABLE="pdp-analytics-nrt-schema-config"





$env:PROCESSING_QUEUE_URL="https://sqs.us-east-1.amazonaws.com/992382450203/lambda_envio_reportes_dlq"
$env:PROCESSING_QUEUE_URL="https://sqs.us-east-1.amazonaws.com/992382450203/pdp-analytics-sqs-queue-integration-processing-data"




$env:SOURCE="mysql"
$env:RAW_BUCKET="uat-temp-992382450203"
$env:BRONZE_BUCKET="uat-temp-992382450203"
$env:ERROR_BUCKET="uat-temp-992382450203"
$env:MANIFEST_BUCKET="uat-temp-992382450203"
$env:TABLE_CONFIG_TABLE="pdp-analytics-nrt-table-config"
$env:SCHEMA_CONFIG_TABLE="pdp-analytics-nrt-schema-config"