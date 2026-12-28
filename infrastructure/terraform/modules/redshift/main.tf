resource "aws_redshiftserverless_namespace" "main" {
  namespace_name       = var.namespace_name
  db_name              = var.db_name
  admin_username       = var.admin_username
  default_iam_role_arn = var.redshift_role_arn
  iam_roles            = [var.redshift_role_arn]
}

resource "aws_redshiftserverless_workgroup" "main" {
  namespace_name      = aws_redshiftserverless_namespace.main.namespace_name
  workgroup_name      = var.workgroup_name
  base_capacity       = 4
  publicly_accessible = true
  enhanced_vpc_routing = false
  security_group_ids  = [var.security_group_id]
  track_name          = "current"

  lifecycle {
    ignore_changes = [
      subnet_ids,
      config_parameter
    ]
  }
}