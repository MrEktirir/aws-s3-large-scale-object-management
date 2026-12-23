locals {
  base  = "${var.project}-${random_id.suffix.hex}"
  paths = [for name in ["orders", "customers", "logs", "product-images", "financial-reports"] : "${local.source.arn}/${name}/*"]
  roles = {
    tag  = "batchoperations.s3.amazonaws.com"
    copy = "batchoperations.s3.amazonaws.com"
  }
}

resource "aws_iam_role" "worker" {
  for_each = local.roles
  name     = "${local.base}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = each.value }
      Condition = { StringEquals = { "aws:SourceAccount" = local.account } }
    }]
  })
  tags = { Project = var.project }
}

resource "aws_iam_role_policy" "batch" {
  for_each = toset(["tag", "copy"])
  role     = aws_iam_role.worker[each.key].id
  name     = each.key
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion"], Resource = "${local.inventory.arn}/manifests/${each.key}/*" },
      { Effect = "Allow", Action = "s3:PutObject", Resource = "${local.inventory.arn}/reports/${each.key}/*" },
      { Effect = "Allow", Action = each.key == "tag" ? ["s3:PutObjectTagging"] : ["s3:GetObject", "s3:GetObjectTagging"], Resource = local.paths }
      ], each.key == "copy" ? [
      { Effect = "Allow", Action = ["s3:PutObject", "s3:PutObjectTagging"], Resource = "${local.destination.arn}/*" }
    ] : [])
  })
}

output "batch_roles" {
  value     = { for k in ["tag", "copy"] : k => aws_iam_role.worker[k].arn }
  sensitive = true
}
