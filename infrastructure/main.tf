resource "random_id" "suffix" {
  byte_length = 6
}

# New buckets stay unversioned. Uploads use S3 Standard unless explicitly overridden.
resource "aws_s3_bucket" "storage" {
  for_each = toset(["source", "inventory", "destination"])

  bucket              = "s3-object-management-${each.key}-${random_id.suffix.hex}"
  force_destroy       = false
  object_lock_enabled = false

  tags = {
    Project = var.project
    Purpose = each.key
  }
}

resource "aws_s3_bucket_public_access_block" "storage" {
  for_each = aws_s3_bucket.storage

  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "storage" {
  for_each = aws_s3_bucket.storage
  bucket   = each.value.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "storage" {
  for_each = aws_s3_bucket.storage
  bucket   = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
