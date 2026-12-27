
output "ec2_role_name" {
  description = "Name of the EC2 IAM role"
  value       = aws_iam_role.ec2.name
}

output "ec2_role_arn" {
  description = "ARN of the EC2 IAM role"
  value       = aws_iam_role.ec2.arn
}

output "ec2_instance_profile_name" {
  description = "Name of the EC2 instance profile"
  value       = aws_iam_instance_profile.ec2.name
}

output "airbyte_user_name" {
  value = aws_iam_user.airbyte.name
}

output "airflow_user_name" {
  value = aws_iam_user.airflow.name
}

output "airflow_user_arn" {
  value = aws_iam_user.airflow.arn
}

output "redshift_role_arn" {
  description = "IAM role ARN for Redshift Serverless S3 access"
  value       = aws_iam_role.redshift.arn
}

output "github_actions_role_arn" {
  description = "IAM role ARN assumed by GitHub Actions through OIDC"
  value       = aws_iam_role.github_actions.arn
}