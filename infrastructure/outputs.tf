output "source_bucket_name" {
  description = "Name of the source bucket."
  value       = aws_s3_bucket.storage["source"].bucket
}

output "inventory_bucket_name" {
  description = "Name of the inventory bucket."
  value       = aws_s3_bucket.storage["inventory"].bucket
}

output "destination_bucket_name" {
  description = "Name of the destination bucket."
  value       = aws_s3_bucket.storage["destination"].bucket
}
