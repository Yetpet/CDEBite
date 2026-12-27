output "github_actions_role_arn" {
  description = "IAM role assumed by GitHub Actions through OIDC"
  value       =  module.iam.github_actions_role_arn
}

output "vpc_id" {
  description = "CDEBite development VPC ID"
  value       = module.networking.vpc_id
}

output "public_subnet_id" {
  description = "CDEBite public subnet ID"
  value       = module.networking.public_subnet_id
}

output "ec2_security_group_id" {
  description = "Security group for the CDEBite EC2 instance"
  value       = module.networking.security_group_id
}

# output "ec2_instance_id" {
#   description = "CDEBite development EC2 instance ID"
#   value       = module.ec2.instance_id
# }

# output "ec2_public_ip" {
#   description = "CDEBite EC2 public IP"
#   value       = module.ec2.public_ip
# }

# output "ec2_private_ip" {
#   description = "CDEBite EC2 private IP"
#   value       = module.ec2.private_ip
# }

output "redshift_subnet_ids" {
  description = "Subnet IDs for Redshift Serverless"
  value       = module.networking.redshift_subnet_ids
}

output "redshift_security_group_id" {
  description = "Security group for Redshift Serverless"
  value       = module.networking.redshift_security_group_id
}

output "redshift_role_arn" {
  description = "IAM role ARN for Redshift Serverless"
  value       = module.iam.redshift_role_arn
}
