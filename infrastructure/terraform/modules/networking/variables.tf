
variable "project_name" {
  description = "Project name"
  type        = string
  default     = "cdebite"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}

variable "vpc_cidr" {
  description = "CIDR block for the project VPC"
  type        = string
  default     = "10.20.0.0/16"
}

variable "public_subnet_cidr" {
  description = "CIDR block for the public subnet"
  type        = string
  default     = "10.20.1.0/24"
}

variable "availability_zone" {
  description = "Availability Zone for the public subnet"
  type        = string
  default     = "eu-west-1a"
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default     = {}
}

variable "redshift_subnet_cidr" {
  description = "CIDR block for the second Redshift public subnet"
  type        = string
}

variable "redshift_availability_zone" {
  description = "Availability Zone for the second Redshift subnet"
  type        = string
}

variable "redshift_allowed_cidr" {
  description = "Public client IP CIDR allowed to connect to Redshift"
  type        = string
}
