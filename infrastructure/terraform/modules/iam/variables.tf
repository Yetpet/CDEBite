
variable "project_name" {
  description = "Name of the project"
  type        = string
  default     = "cdebite"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default     = {}
}


variable "data_bucket_arn" {
  description = "ARN of the CDEBite data lake bucket"
  type        = string
}


variable "cloudwatch_log_group_arns" {
  description = "CloudWatch log group ARNs accessible by EC2"
  type        = list(string)
}

variable "ecr_repository_arn" {
  description = "ECR repository ARN for GitHub Actions image publishing"
  type        = string
}
