output "namespace_arn" {
  value = aws_redshiftserverless_namespace.main.arn
}

output "workgroup_arn" {
  value = aws_redshiftserverless_workgroup.main.arn
}

output "workgroup_endpoint" {
  value = aws_redshiftserverless_workgroup.main.endpoint
}