
module "iam" {
  source = "../../modules/iam"


  project_name    = "cdebite"
  environment     = "dev"
  data_bucket_arn = module.s3.bucket_arn
  cloudwatch_log_group_arns = [
    aws_cloudwatch_log_group.airflow.arn,
    aws_cloudwatch_log_group.airbyte.arn
  ]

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

resource "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"

  client_id_list = [
    "sts.amazonaws.com"
  ]

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}


resource "aws_iam_role" "github_actions" {
  name = "cdebite-github-actions-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          Federated = aws_iam_openid_connect_provider.github.arn
        }

        Action = "sts:AssumeRoleWithWebIdentity"

        Condition = {
          StringEquals = {
            "token.actions.githubusercontent.com:aud"                 = "sts.amazonaws.com"
            "token.actions.githubusercontent.com:sub"                 = "repo:Yetpet@50325572/CDEBite@1496710701:ref:refs/heads/main"
            "token.actions.githubusercontent.com:repository_id"       = "1496710701"
            "token.actions.githubusercontent.com:repository_owner_id" = "50325572"
            "token.actions.githubusercontent.com:ref"                 = "refs/heads/main"
          }
        }
      }
    ]
  })

  tags = {
    Project     = "CDEBite"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}
