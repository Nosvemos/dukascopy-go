// Package cloud uploads files to S3-compatible object storage (AWS S3,
// Cloudflare R2, Google Cloud Storage, MinIO, Wasabi) using AWS Signature
// Version 4, without depending on an AWS SDK.
//
// [ParseCloudURI] turns a URI such as s3://bucket/path/key.parquet into an
// [S3Config], reading the endpoint, region and credentials from the standard
// AWS_* environment variables. [UploadFile] and [UploadBytes] then send the
// object in a single PUT, so objects are limited to [MaxSinglePutSize].
package cloud
