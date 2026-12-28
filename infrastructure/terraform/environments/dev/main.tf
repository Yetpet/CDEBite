
module "iam" {
  source = "../../modules/iam"


  project_name    = "cdebite"
  environment     = "dev"
  data_bucket_arn = module.s3.bucket_arn
  cloudwatch_log_group_arns = [
    aws_cloudwatch_log_group.airflow.arn,
    aws_cloudwatch_log_group.airbyte.arn
  ]
  ecr_repository_arn = module.ecr.repository_arn

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}


module "s3" {
  source = "../../modules/s3"

  bucket_name = "cdebite-data-6163"

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}


resource "aws_cloudwatch_log_group" "airflow" {
  name              = "/cdebite/dev/airflow"
  retention_in_days = 14

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}

resource "aws_cloudwatch_log_group" "airbyte" {
  name              = "/cdebite/dev/airbyte"
  retention_in_days = 14

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}


module "networking" {
  source = "../../modules/networking"

  project_name               = "cdebite"
  environment                = "dev"
  vpc_cidr                   = "10.20.0.0/16"
  public_subnet_cidr         = "10.20.1.0/24"
  availability_zone          = "eu-west-1a"
  redshift_subnet_cidr       = "10.20.2.0/24"
  redshift_availability_zone = "eu-west-1b"
  redshift_allowed_cidr      = "102.88.108.151/32"

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}

module "ecr" {
  source = "../../modules/ecr"

  repository_name = "cdebite-airflow"

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}


module "redshift" {
  source = "../../modules/redshift"

  namespace_name    = "cdebite-dev"
  workgroup_name    = "cdebite-dev-workgroup"
  db_name           = "dev"
  admin_username    = "admin"
  redshift_role_arn = module.iam.redshift_role_arn
  security_group_id = module.networking.redshift_security_group_id
}

# module "ec2" {
#   source = "../../modules/ec2"

#   project_name          = "cdebite"
#   environment           = "dev"
#   instance_type         = "m7i-flex.large"
#   subnet_id             = module.networking.public_subnet_id
#   security_group_id     = module.networking.security_group_id
#   instance_profile_name = module.iam.ec2_instance_profile_name
#   root_volume_size      = 50

#   tags = {
#     Project     = "CDEBite"
#     Environment = "dev"
#     ManagedBy   = "Terraform"
#   }
# }
