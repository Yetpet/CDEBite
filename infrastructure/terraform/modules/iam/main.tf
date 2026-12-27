data "aws_caller_identity" "current" {}

resource "aws_iam_role" "ec2" {
  name = "${var.project_name}-${var.environment}-ec2-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          Service = "ec2.amazonaws.com"
        }

        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_instance_profile" "ec2" {
  name = "${var.project_name}-${var.environment}-ec2-profile"
  role = aws_iam_role.ec2.name

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.ec2.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}


resource "aws_iam_policy" "s3_data_lake" {
  name        = "${var.project_name}-${var.environment}-s3-data-lake-access"
  description = "Allows EC2 to read and write objects in the CDEBite data lake"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Action = [
          "s3:GetBucketLocation",
          "s3:ListBucket",
          "s3:ListBucketMultipartUploads"
        ]

        Resource = var.data_bucket_arn
      },
      {
        Effect = "Allow"

        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]

        Resource = "${var.data_bucket_arn}/*"
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "s3_data_lake" {
  role       = aws_iam_role.ec2.name
  policy_arn = aws_iam_policy.s3_data_lake.arn
}


resource "aws_iam_policy" "cloudwatch_logs" {
  name        = "${var.project_name}-${var.environment}-cloudwatch-logs"
  description = "Allows EC2 to write application logs to CDEBite CloudWatch log groups"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Action = [
          "logs:CreateLogStream",
          "logs:DescribeLogStreams",
          "logs:PutLogEvents"
        ]

        Resource = [
          for arn in var.cloudwatch_log_group_arns : "${arn}:*"
        ]
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "cloudwatch_logs" {
  role       = aws_iam_role.ec2.name
  policy_arn = aws_iam_policy.cloudwatch_logs.arn
}



resource "aws_iam_policy" "ssm_parameters" {
  name        = "${var.project_name}-${var.environment}-ssm-parameters"
  description = "Allows EC2 to retrieve CDEBite database credentials"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Action = [
          "ssm:GetParameter",
          "ssm:GetParameters"
        ]

        # Resource = [
        #   "arn:aws:ssm:eu-west-1:*:parameter/cdebite/dev/database/*"
        # ]
        Resource = [
          "arn:aws:ssm:eu-west-1:${data.aws_caller_identity.current.account_id}:parameter/cdebite/dev/database/*"
        ]
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "ssm_parameters" {
  role       = aws_iam_role.ec2.name
  policy_arn = aws_iam_policy.ssm_parameters.arn
}

# Existing Airbyte IAM user
resource "aws_iam_user" "airbyte" {
  name = "cdebite-airbyte-s3"
  path = "/"
}

# Existing Airbyte S3 access policy
resource "aws_iam_policy" "airbyte_s3_write" {
  name = "CDEBite-Airbyte-S3-Write"
  path = "/"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation",
          "s3:ListBucketMultipartUploads"
        ]
        Resource = "arn:aws:s3:::cdebite-data-6163"
      },
      {
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:DeleteObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]
        Resource = "arn:aws:s3:::cdebite-data-6163/*"
      }
    ]
  })
}

# Attach the existing policy to the existing Airbyte user
resource "aws_iam_user_policy_attachment" "airbyte_s3_write" {
  user       = aws_iam_user.airbyte.name
  policy_arn = aws_iam_policy.airbyte_s3_write.arn
}

# Dedicated Airflow IAM user
resource "aws_iam_user" "airflow" {
  name = "${var.project_name}-${var.environment}-airflow"
  path = "/"

  tags = var.tags
}

# Airflow S3 access policy
resource "aws_iam_policy" "airflow_s3" {
  name        = "${var.project_name}-${var.environment}-airflow-s3-access"
  description = "Allows Airflow to read Bronze data and write Bronze and Silver outputs"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid      = "GetBucketLocation"
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation"]
        Resource = var.data_bucket_arn
      },
      {
        Sid    = "ListBronzeAndSilver"
        Effect = "Allow"
        Action = ["s3:ListBucket"]
        Resource = var.data_bucket_arn

        Condition = {
          StringLike = {
            "s3:prefix" = [
              "bronze",
              "bronze/*",
              "silver",
              "silver/*"
            ]
          }
        }
      },
      {
        Sid      = "ReadBronzeAndSilver"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = [
          "${var.data_bucket_arn}/bronze/*",
          "${var.data_bucket_arn}/silver/*"
        ]
      },
      {
        Sid    = "WriteBronzeAndSilver"
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]
        Resource = [
          "${var.data_bucket_arn}/bronze/google_drive_parquet/*",
          "${var.data_bucket_arn}/bronze/_control/ingestion_manifest/*",
          "${var.data_bucket_arn}/silver/*"
        ]
      }
    ]
  })

  tags = var.tags
}

# Attach S3 access policy to Airflow
resource "aws_iam_user_policy_attachment" "airflow_s3" {
  user       = aws_iam_user.airflow.name
  policy_arn = aws_iam_policy.airflow_s3.arn
}

# IAM role assumed by Redshift Serverless
resource "aws_iam_role" "redshift" {
  name = "${var.project_name}-${var.environment}-redshift-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = [
          "redshift-serverless.amazonaws.com",
          "redshift.amazonaws.com"
        ]
      }
      Action = "sts:AssumeRole"
    }]
  })

  tags = merge(var.tags, {
    Name = "${var.project_name}-${var.environment}-redshift-role"
  })
}

# Read-only access to curated Silver data in S3
resource "aws_iam_policy" "redshift_s3_read" {
  name        = "${var.project_name}-${var.environment}-redshift-s3-read"
  description = "Read-only access to CDEBite Silver data for Redshift"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:ListBucket"
        ]
        Resource = var.data_bucket_arn
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "silver",
              "silver/*"
            ]
          }
        }
      },
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject"
        ]
        Resource = "${var.data_bucket_arn}/silver/*"
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "redshift_s3_read" {
  role       = aws_iam_role.redshift.name
  policy_arn = aws_iam_policy.redshift_s3_read.arn
}

# Allow Airflow to obtain temporary credentials for the CDEBite Redshift workgroup
resource "aws_iam_policy" "airflow_redshift" {
  name        = "${var.project_name}-${var.environment}-airflow-redshift-access"
  description = "Allows Airflow to authenticate to the CDEBite Redshift Serverless workgroup"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ConnectToCDEBiteRedshift"
        Effect = "Allow"

        Action = [
          "redshift-serverless:GetCredentials",
          "redshift-serverless:GetWorkgroup",
        ]

        Resource = "arn:aws:redshift-serverless:eu-west-1:488880585840:workgroup/260f7aac-ad9e-4d5b-9980-9b881f07f474"
      },
      {
        Sid    = "ExecuteCDEBiteRedshiftStatements"
        Effect = "Allow"

        Action = [
          "redshift-data:ExecuteStatement",
          "redshift-data:BatchExecuteStatement",
          "redshift-data:DescribeStatement",
          "redshift-data:GetStatementResult",
        ]

        Resource = "*"
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_user_policy_attachment" "airflow_redshift" {
  user       = aws_iam_user.airflow.name
  policy_arn = aws_iam_policy.airflow_redshift.arn
}

resource "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"

  client_id_list = ["sts.amazonaws.com"]

  tags = var.tags
}

resource "aws_iam_role" "github_actions" {
  name = "${var.project_name}-github-actions-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [{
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
    }]
  })

  tags = var.tags
}


# Allow GitHub Actions to publish Airflow images to ECR
resource "aws_iam_policy" "github_ecr_push" {
  name        = "${var.project_name}-${var.environment}-github-ecr-push"
  description = "Allows GitHub Actions to publish CDEBite Airflow images to ECR"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid      = "ECRAuthorization"
        Effect   = "Allow"
        Action   = ["ecr:GetAuthorizationToken"]
        Resource = "*"
      },
      {
        Sid    = "ECRPush"
        Effect = "Allow"

        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:CompleteLayerUpload",
          "ecr:InitiateLayerUpload",
          "ecr:UploadLayerPart",
          "ecr:PutImage",
          "ecr:BatchGetImage",
          "ecr:GetDownloadUrlForLayer",
          "ecr:DescribeImages",
          "ecr:DescribeRepositories"
        ]

        Resource = var.ecr_repository_arn
      }
    ]
  })

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "github_ecr_push" {
  role       = aws_iam_role.github_actions.name
  policy_arn = aws_iam_policy.github_ecr_push.arn
}