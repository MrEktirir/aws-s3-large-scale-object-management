data "aws_caller_identity" "current" {}

locals {
  account     = data.aws_caller_identity.current.account_id
  source      = aws_s3_bucket.storage["source"]
  inventory   = aws_s3_bucket.storage["inventory"]
  destination = aws_s3_bucket.storage["destination"]
}

resource "aws_s3_bucket_policy" "delivery" {
  bucket = local.inventory.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "s3.amazonaws.com" }
      Action    = "s3:PutObject"
      Resource  = "${local.inventory.arn}/inventory/*"
      Condition = {
        ArnEquals = { "aws:SourceArn" = local.source.arn }
        StringEquals = {
          "aws:SourceAccount" = local.account
          "s3:x-amz-acl"      = "bucket-owner-full-control"
        }
      }
    }]
  })
}

resource "aws_s3_bucket_inventory" "daily" {
  depends_on               = [aws_s3_bucket_policy.delivery]
  bucket                   = local.source.id
  name                     = "daily"
  included_object_versions = "Current"
  optional_fields          = ["Size", "LastModifiedDate", "StorageClass", "ETag", "EncryptionStatus"]
  schedule { frequency = "Daily" }
  destination {
    bucket {
      account_id = local.account
      bucket_arn = local.inventory.arn
      format     = "CSV"
      prefix     = "inventory"
      encryption {
        sse_s3 {}
      }
    }
  }
}
