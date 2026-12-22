terraform {
  required_version = ">= 1.0"
  
  required_providers {
    prefect = {
      source  = "prefecthq/prefect"
      version = "~> 2.0"
    }
    aws = {
      source  = "hashicorp/aws"
      version = "~>6"
    }
  }
}

terraform {
  backend "s3" {
    encrypt        = true
    dynamodb_table = "terraform-locks-production"
  }
}

locals {
  name_suffix = terraform.workspace == "default" ? "" : "-${terraform.workspace}"
  cluster_name = "analytics${local.name_suffix}"
  domain_name = "analytics.globalnaturewatch.org"
  ecr_repos = {
    gnw-analytics-api       = "API service image"
    gnw-analytics-pipelines = "Pipelines/automation image"
  }

}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_vpc" "selected" {
  id = var.vpc
}

provider "aws" {
    region = var.region
}

# ACM Certificate for HTTPS
resource "aws_acm_certificate" "analytics" {
  domain_name       = local.domain_name
  validation_method = "DNS"

  lifecycle {
    create_before_destroy = true
  }

  tags = {
    Name        = "analytics-cert${local.name_suffix}"
    Environment = terraform.workspace
    Project     = "Zeno"
  }
}

# Certificate validation (will wait for DNS records to be created)
resource "aws_acm_certificate_validation" "analytics" {
  certificate_arn = aws_acm_certificate.analytics.arn

  # This will wait until the certificate is validated
  # Make sure DNS records are created before applying this
  timeouts {
    create = "45m"
  }
}

resource "aws_ecr_repository" "gnw_ecr_repos" {
  for_each             = local.ecr_repos
  name                 = each.key
  image_tag_mutability = "IMMUTABLE"
}

resource "aws_ecr_lifecycle_policy" "staged_ecr_policy" {
  for_each   = aws_ecr_repository.gnw_ecr_repos
  repository = each.value.name

  policy = jsonencode({
    rules = [
      # Keep the last 20 releases
      {
        rulePriority = 1
        description  = "Keep last 20 release-* images"
        selection = {
          tagStatus     = "tagged"
          tagPrefixList = ["release-"]
          countType     = "imageCountMoreThan"
          countNumber   = 20
        }
        action = { type = "expire" }
      },

      # Expire PR/test/branch images older than 30 days
      {
        rulePriority = 2
        description  = "Expire ephemeral images (for feature branches) older than 60 days"
        selection = {
          tagStatus     = "tagged"
          tagPrefixList = ["branch-"]
          countType     = "sinceImagePushed"
          countUnit     = "days"
          countNumber   = 60
        }
        action = { type = "expire" }
      },

      # Expire untagged images older than 14 days (failed uploads, etc.)
      {
        rulePriority = 3
        description  = "Expire untagged images older than 14 days"
        selection = {
          tagStatus   = "untagged"
          countType   = "sinceImagePushed"
          countUnit   = "days"
          countNumber = 14
        }
        action = { type = "expire" }
      }
    ]
  })
}


module "gnw_ecs_cluster" {
  source = "terraform-aws-modules/ecs/aws"
  version = "6.3.0"

  cluster_name = "analytics${local.name_suffix}"
  create_task_exec_iam_role = true
  default_capacity_provider_strategy = {
    FARGATE = { weight = 100 }
  }

  services = {
    dask_scheduler = {
      cpu    = 4096
      memory = 16384
      assign_public_ip = true
      name = "dask-scheduler${local.name_suffix}"
      desired_count = 1
      enable_autoscaling = false

      health_check_grace_period_seconds = 300
      container_definitions = {
        scheduler = {
          cpu       = 4096
          memory    = 16384
          essential = true
          image     = var.api_image

          command = [
            "dask-scheduler",
            "--host", "0.0.0.0",
            "--port", "8786",
            "--dashboard-address", "0.0.0.0:8787",
            "--protocol", "tcp"
          ]

          portMappings = [
            {
              name          = "scheduler"
              containerPort = 8786
              hostPort      = 8786
              protocol      = "tcp"
            },
            {
              name          = "dashboard"
              containerPort = 8787
              hostPort      = 8787
              protocol      = "tcp"
            }
          ]

          environment = [
            {
              name  = "PYTHONPATH"
              value = "/app"
            },
            {
              name  = "API_KEY"
              value = var.api_key
            },
            {
              name  = "AWS_SECRET_ACCESS_KEY"
              value = var.aws_secret_access_key
            },
            {
              name  = "AWS_ACCESS_KEY_ID"
              value = var.aws_access_key_id
            }
          ]

          readonlyRootFilesystem = false
        }
      }

      load_balancer = {
        scheduler = {
          target_group_arn = module.dask_nlb.target_groups["dask_scheduler"].arn
          container_name = "scheduler"
          container_port = 8786
        }
        dashboard = {
          target_group_arn = module.alb.target_groups["dask_dashboard"].arn
          container_name = "scheduler"
          container_port = 8787
        }
      }

      enable_cloudwatch_logging = true
      subnet_ids = var.subnet_ids
      security_group_ids = [aws_security_group.dask_scheduler.id]
    }
  }
}

resource "terraform_data" "wait_for_scheduler_health" {
  depends_on = [module.gnw_ecs_cluster]

  provisioner "local-exec" {
    command = <<-EOF
      echo "Waiting for dask scheduler to be stable..."
      aws ecs wait services-stable \
        --cluster ${module.gnw_ecs_cluster.cluster_name} \
        --services dask-scheduler${local.name_suffix} \
        --region ${data.aws_region.current.name}

      aws elbv2 wait target-in-service \
        --target-group-arn ${module.dask_nlb.target_groups["dask_scheduler"].arn} \
        --region ${data.aws_region.current.name}
      echo "Scheduler is ready!"
    EOF
  }
  triggers_replace = {
    always_run = timestamp()
  }
}

module "analytics" {
  source = "terraform-aws-modules/ecs/aws//modules/service"
  version = "6.3.0"

  cluster_arn = module.gnw_ecs_cluster.cluster_arn
  name = "analytics${local.name_suffix}"

  health_check_grace_period_seconds = 300

  depends_on = [ terraform_data.wait_for_scheduler_health, aws_security_group.analytics_api ]

  cpu    = 8192
  memory = 32768
  assign_public_ip = true

  # Enable autoscaling
  enable_autoscaling = true
  autoscaling_min_capacity = 1
  autoscaling_max_capacity = 30

  autoscaling_policies = {
    cpu_scaling = {
      policy_type = "TargetTrackingScaling"
      target_tracking_scaling_policy_configuration = {
        target_value = 40.0
        predefined_metric_specification = {
          predefined_metric_type = "ECSServiceAverageCPUUtilization"
        }
        scale_out_cooldown = 10
        scale_in_cooldown = 300
      }
    }

    memory_scaling = {
      policy_type = "TargetTrackingScaling"
      target_tracking_scaling_policy_configuration = {
        target_value = 50.0
        predefined_metric_specification = {
          predefined_metric_type = "ECSServiceAverageMemoryUtilization"
        }
        scale_out_cooldown = 60
        scale_in_cooldown = 300
      }
    }
  }

  # Container definition(s)
  container_definitions = {
    api = {
      cpu       = 8192
      memory    = 32768
      essential = true
      portMappings = [
        {
            name          = "api"
            containerPort = 8000
            hostPort      = 8000
            protocol      = "tcp"
        }
      ]
      image     = var.api_image
      command   = ["newrelic-admin", "run-program", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
      readonlyRootFilesystem = false
      environment = [
        {
          name = "PYTHONPATH"
          value = "/app"
        },
        {
          name = "API_KEY"
          value = var.api_key
        },
        {
          name = "AWS_SECRET_ACCESS_KEY"
          value = var.aws_secret_access_key
        },
        {
          name = "AWS_ACCESS_KEY_ID"
          value = var.aws_access_key_id
        },
        {
          name  = "ANALYSES_TABLE_NAME"
          value = aws_dynamodb_table.analyses.name
        },
        {
          name  = "ANALYSIS_RESULTS_BUCKET_NAME"
          value = aws_s3_bucket.analysis_results.bucket
        },
        {
          name  = "DASK_SCHEDULER_ADDRESS"
          value = "tcp://${module.dask_nlb.dns_name}:8786"
        },
        {
          name = "NEW_RELIC_LICENSE_KEY"
          value = var.new_relic_license_key
        },
        {
          name  = "NEW_RELIC_ENVIRONMENT"
          value = var.new_relic_environment
        },
        {
          name  = "LOCAL_CLUSTER_AREA_THRESHOLD_HA"
          value = tostring(var.local_cluster_area_threshold_ha)
        },
        {
          name  = "PYICEBERG_CATALOG__AOIS__TYPE"
          value = "rest"
        },
        {
          name  = "PYICEBERG_CATALOG__AOIS__URI"
          value = "https://s3tables.${data.aws_region.current.name}.amazonaws.com/iceberg"
        },
        {
          name  = "PYICEBERG_CATALOG__AOIS__WAREHOUSE"
          value = aws_s3tables_table_bucket.tables.arn
        },
        {
          name  = "PYICEBERG_CATALOG__AOIS__REST__SIGV4_ENABLED"
          value = "true"
        },
        {
          name  = "PYICEBERG_CATALOG__AOIS__REST__SIGNING_NAME"
          value = "s3tables"
        },
        {
          name  = "PYICEBERG_CATALOG__AOIS__REST__SIGNING_REGION"
          value = data.aws_region.current.name
        }
      ]
      enable_cloudwatch_logging = true
    }
  }

  load_balancer = {
    service = {
      target_group_arn = module.alb.target_groups["ex_ecs"].arn
      container_name   = "api"
      container_port   = 8000
    }
  }

  subnet_ids = var.subnet_ids
  security_group_ids = [aws_security_group.analytics_api.id]
}

module "dask_cluster_manager" {
  source = "terraform-aws-modules/ecs/aws//modules/service"
  version = "6.3.0"

  cpu    = 1024
  memory = 4096
  assign_public_ip = true
  name = "dask-manager${local.name_suffix}"
  cluster_arn = module.gnw_ecs_cluster.cluster_arn

  depends_on = [ terraform_data.wait_for_scheduler_health ]

  health_check_grace_period_seconds = 300
  desired_count = 1
  enable_autoscaling = false

  runtime_platform = {
    cpu_architecture        = "X86_64"  # or "ARM64"
    operating_system_family = "LINUX"
  }
  container_definitions = {
    dask_cluster_manager = {
      cpu       = 1024
      memory    = 4096
      essential = true
      image     = var.api_image

      command = [
        "python",
        "/app/dask_cluster/start_cluster.py",
      ]
      environment = [
        {
          name  = "PYTHONPATH"
          value = "/app"
        },
        {
          name  = "API_KEY"
          value = var.api_key
        },
        {
          name  = "AWS_SECRET_ACCESS_KEY"
          value = var.aws_secret_access_key
        },
        {
          name  = "AWS_ACCESS_KEY_ID"
          value = var.aws_access_key_id
        },
        {
          name  = "DASK_SCHEDULER_ADDRESS"
          value = "tcp://${module.dask_nlb.dns_name}:8786"
        },
        {
          name  = "DASK_VPC"
          value = var.vpc
        },
        {
          name  = "DASK_CLUSTER_ARN"
          value = "arn:aws:ecs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:cluster/${local.cluster_name}"
        },
        {
          name  = "DASK_WORKER_TASK_DEFINITION_ARN"
          value = aws_ecs_task_definition.dask_worker.arn
        },
        {
          name  = "DASK_WORKER_SECURITY_GROUP"
          value = aws_security_group.dask_workers.id
        }
      ]

      readonlyRootFilesystem = false
    }
  }

  subnet_ids = var.subnet_ids
  security_group_ids = [aws_security_group.dask_manager.id]
}

module "alb" {
  source  = "terraform-aws-modules/alb/aws"
  version = "~> 9.0"

  name = "analytics${local.name_suffix}"

  load_balancer_type = "application"

  vpc_id  = var.vpc
  subnets = var.subnet_ids

  # For example only
  enable_deletion_protection = false

  # Security Group - Updated to allow HTTPS
  security_group_ingress_rules = {
    all_http = {
      from_port   = 80
      to_port     = 80
      ip_protocol = "tcp"
      cidr_ipv4   = "0.0.0.0/0"
    }
    all_https = {
      from_port   = 443
      to_port     = 443
      ip_protocol = "tcp"
      cidr_ipv4   = "0.0.0.0/0"
    }
    dask_dashboard = {
      from_port = 8787
      to_port = 8787
      ip_protocol = "tcp"
      cidr_ipv4 = "0.0.0.0/0"
    }
  }
  security_group_egress_rules = {
    all = {
      ip_protocol = "-1"
      cidr_ipv4   = "10.0.0.0/16"
    }
  }

  listeners = {
    # HTTP listener - keep forwarding for now, redirect to HTTPS later
    ex_http = {
      port     = 80
      protocol = "HTTP"

      forward = {
        target_group_key = "ex_ecs"
      }
    }

    # HTTPS listener for main API
    ex_https = {
      port            = 443
      protocol        = "HTTPS"
      certificate_arn = aws_acm_certificate_validation.analytics.certificate_arn

      forward = {
        target_group_key = "ex_ecs"
      }
    }

    # Dask dashboard - keep on HTTP for now (or add HTTPS if needed)
    dask_dashboard = {
      port = 8787
      protocol = "HTTP"
      forward = {
        target_group_key = "dask_dashboard"
      }
    }
  }

  target_groups = {
    ex_ecs = {
      backend_protocol                  = "HTTP"
      backend_port                      = 8000
      target_type                       = "ip"
      deregistration_delay              = 5
      load_balancing_cross_zone_enabled = true

      health_check = {
        enabled             = true
        healthy_threshold   = 5
        interval            = 30
        matcher             = "200"
        path                = "/"
        port                = "traffic-port"
        protocol            = "HTTP"
        timeout             = 5
        unhealthy_threshold = 2
      }

      create_attachment = false
    }

    dask_dashboard = {
      backend_protocol = "HTTP"
      backend_port = 8787
      target_type = "ip"
      deregistration_delay = 5
      load_balancing_cross_zone_enabled = true
      health_check = {
        enabled = true
        healthy_threshold = 2
        interval = 30
        matcher = "200"
        path = "/status"
        port = "traffic-port"
        protocol = "HTTP"
        timeout = 5
        unhealthy_threshold = 2
      }
      create_attachment = false
    }
  }
}

resource "aws_ecs_task_definition" "dask_worker" {
  family                   = "dask-worker${local.name_suffix}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = 8192
  memory                   = 32768
  execution_role_arn       = module.gnw_ecs_cluster.task_exec_iam_role_arn

  runtime_platform {
    cpu_architecture        = "X86_64"  # or "ARM64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([
    {
      name  = "dask-worker"
      image = var.api_image

      environment = [
        {
          name  = "PYTHONPATH"
          value = "/app"
        },
        {
          name  = "API_KEY"
          value = var.api_key
        },
        {
          name  = "AWS_SECRET_ACCESS_KEY"
          value = var.aws_secret_access_key
        },
        {
          name  = "AWS_ACCESS_KEY_ID"
          value = var.aws_access_key_id
        }
      ]
    }
  ])
}

module "dask_nlb" {
  source  = "terraform-aws-modules/alb/aws"
  version = "~> 9.0"

  name               = "dask${local.name_suffix}"
  load_balancer_type = "network"
  vpc_id             = var.vpc
  subnets            = var.subnet_ids
  enable_deletion_protection = false

  internal = true

  listeners = {
    dask_scheduler = {
      port     = 8786
      protocol = "TCP"
      forward = {
        target_group_key = "dask_scheduler"
      }
    }
  }

  target_groups = {
    dask_scheduler = {
      protocol = "TCP"
      port = 8786
      target_type = "ip"
      deregistration_delay = 5
      load_balancing_cross_zone_enabled = true

      create_attachment = false
      health_check = {
        enabled = true
        healthy_threshold = 2
        interval = 30
        port = "traffic-port"
        protocol = "TCP"
        timeout = 5
        unhealthy_threshold = 2
      }
    }
  }

  security_group_ingress_rules = {
    alb_ingress_8786_api = {
      type                     = "ingress"
      from_port                = 8786
      to_port                  = 8786
      protocol                 = "tcp"
      description              = "Dask Scheduler Port for api and workers"
      cidr_ipv4 = data.aws_vpc.selected.cidr_block
    }
    alb_ingress_8787_api = {
      type                     = "ingress"
      from_port                = 8787
      to_port                  = 8787
      protocol                 = "tcp"
      description              = "Dask Scheduler Port for api and workers"
      cidr_ipv4 = data.aws_vpc.selected.cidr_block
    }
  }

  security_group_egress_rules = {
    all_traffic = {
      ip_protocol = "-1"
      cidr_ipv4   = "0.0.0.0/0"
    }
  }
}

# Create dedicated security groups separately
resource "aws_security_group" "analytics_api" {
  name_prefix = "analytics-api${local.name_suffix}-"
  vpc_id      = var.vpc
  description = "Security group for analytics API service"

  ingress {
    from_port       = 8000
    to_port         = 8000
    protocol        = "tcp"
    security_groups = [module.alb.security_group_id]
    description     = "Allow ALB to reach API service"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "Allow all outbound traffic"
  }

  tags = {
    Name = "analytics-api${local.name_suffix}"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "dask_scheduler" {
  name_prefix = "dask-scheduler${local.name_suffix}-"
  vpc_id      = var.vpc
  description = "Security group for Dask scheduler"

  # Allow scheduler port from NLB
  ingress {
    from_port       = 8786
    to_port         = 8786
    protocol        = "tcp"
    security_groups = [module.dask_nlb.security_group_id]
    description     = "Allow NLB to reach Dask scheduler"
  }

  # Allow dashboard port from ALB
  ingress {
    from_port       = 8787
    to_port         = 8787
    protocol        = "tcp"
    security_groups = [module.alb.security_group_id]
    description     = "Allow ALB to reach Dask dashboard"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "dask-scheduler${local.name_suffix}"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "dask_manager" {
  name_prefix = "dask-manager${local.name_suffix}-"
  vpc_id      = var.vpc
  description = "Security group for Dask cluster manager"

  # Allow all TCP from VPC for scheduler communication
  ingress {
      from_port   = 0
      to_port     = 65535
      protocol    = "tcp"
      description = "Allow all TCP traffic from within the VPC for scheduler communication"
      cidr_blocks   = [data.aws_vpc.selected.cidr_block]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "dask-manager${local.name_suffix}"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "dask_workers" {
  name_prefix = "dask-workers${local.name_suffix}"
  vpc_id      = var.vpc

  ingress {
    from_port   = 0
    to_port     = 65535
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.selected.cidr_block]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "dask-workers${local.name_suffix}"
  }
}

###############################################################
#     Infrastructure for AwsDynamoDbS3AnalysisRepository      #
###############################################################

resource "aws_s3_bucket" "analysis_results" {
  bucket = "gnw-analytics-api-analysis-results${local.name_suffix}"

  tags = {
    Environment = "Staging"
    Project     = "Zeno"
  }
}

# A points export is tied to the alerts version it was made from, and a new
# version each week means a new export, so older files are only reached through
# stale links.
resource "aws_s3_bucket_lifecycle_configuration" "analysis_results" {
  bucket = aws_s3_bucket.analysis_results.id

  rule {
    id     = "expire-points-exports"
    status = "Enabled"

    filter {
      prefix = "integrated_alerts_points_export/"
    }

    expiration {
      days = 30
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  # The same for fire alerts, but their counts version changes daily, so a
  # file is stale after a day; a week leaves room for a link still in use.
  rule {
    id     = "expire-viirs-points-exports"
    status = "Enabled"

    filter {
      prefix = "viirs_fire_alerts_points_export/"
    }

    expiration {
      days = 7
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_dynamodb_table" "analyses" {
  name         = "Analyses${local.name_suffix}"
  billing_mode = "PAY_PER_REQUEST" # On-demand, scales automatically. Suitable for variable workloads.
  hash_key     = "resource_id"

  attribute {
    name = "resource_id"
    type = "S"
  }

  tags = {
    Environment = "Staging"
    Project     = "Zeno"
  }
}

# Create an IAM policy that grants access to the specific DDB table and S3 bucket
data "aws_iam_policy_document" "ecs_task_analysis_access" {
  statement {
    effect = "Allow"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:Scan"
    ]
    resources = [aws_dynamodb_table.analyses.arn]
  }
  statement {
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject"
    ]
    resources = ["${aws_s3_bucket.analysis_results.arn}/*"]
  }
  # Allow listing the bucket (often needed for SDKs)
  statement {
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.analysis_results.arn]
  }
  # Read and write the custom AOI Iceberg tables
  statement {
    effect = "Allow"
    actions = [
      "s3tables:GetTableBucket",
      "s3tables:GetNamespace",
      "s3tables:ListTables",
      "s3tables:GetTable",
      "s3tables:GetTableMetadataLocation",
      "s3tables:UpdateTableMetadataLocation",
      "s3tables:GetTableData",
      "s3tables:PutTableData",
    ]
    resources = [
      aws_s3tables_table_bucket.tables.arn,
      "${aws_s3tables_table_bucket.tables.arn}/table/*",
    ]
  }
}

# Iceberg tables, which S3 Tables compacts and cleans up
resource "aws_s3tables_table_bucket" "tables" {
  name = "lcl-tables${local.name_suffix}"
}

# Read-only access to the VIIRS fire alerts table for other AWS accounts' roles:
# gfw-tile-cache's datashader tiles, in the GFW account, load the last year of
# alerts from it. Production only. Each role also needs these s3tables actions
# on this bucket in its own account's IAM policy.
locals {
  viirs_table_readers = terraform.workspace == "default" ? [
    "arn:aws:iam::401951483516:role/gfw-tile-cache-ECS_TaskRole",
  ] : []
}

data "aws_iam_policy_document" "tables_bucket" {
  # the Iceberg REST catalog's config and namespace lookups
  statement {
    sid       = "ViirsTableReadersBucket"
    actions   = ["s3tables:GetTableBucket", "s3tables:GetNamespace"]
    resources = [aws_s3tables_table_bucket.tables.arn]
    principals {
      type        = "AWS"
      identifiers = local.viirs_table_readers
    }
  }
  # loading the table's metadata and reading its data files
  statement {
    sid = "ViirsTableReadersTable"
    actions = [
      "s3tables:GetTable",
      "s3tables:GetTableMetadataLocation",
      "s3tables:GetTableData",
    ]
    resources = ["${aws_s3tables_table_bucket.tables.arn}/table/*"]
    principals {
      type        = "AWS"
      identifiers = local.viirs_table_readers
    }
    condition {
      test     = "StringEquals"
      variable = "s3tables:namespace"
      values   = [aws_s3tables_namespace.alerts.namespace]
    }
    condition {
      test     = "StringEquals"
      variable = "s3tables:tableName"
      values   = ["viirs_fire_alerts"]
    }
  }
}

resource "aws_s3tables_table_bucket_policy" "tables" {
  count            = length(local.viirs_table_readers) > 0 ? 1 : 0
  table_bucket_arn = aws_s3tables_table_bucket.tables.arn
  resource_policy  = data.aws_iam_policy_document.tables_bucket.json
}

# Alert points written by the pipelines, such as VIIRS fire alerts. The pipelines
# create the tables, since this provider can't declare their partitions.
resource "aws_s3tables_namespace" "alerts" {
  namespace        = "alerts"
  table_bucket_arn = aws_s3tables_table_bucket.tables.arn
}

resource "aws_s3tables_namespace" "custom" {
  namespace        = "custom"
  table_bucket_arn = aws_s3tables_table_bucket.tables.arn
}

# Schema matches the API's custom AOI repository, which adds the s2_cell partition
# on first use (this resource can't declare partitions). S3 Tables' default
# maintenance compacts files and expires old snapshots.
resource "aws_s3tables_table" "custom_aois" {
  name             = "custom_aois"
  namespace        = aws_s3tables_namespace.custom.namespace
  table_bucket_arn = aws_s3tables_table_bucket.tables.arn
  format           = "ICEBERG"

  metadata {
    iceberg {
      schema {
        field {
          name     = "aoi_id"
          type     = "string"
          required = true
        }
        field {
          name     = "name"
          type     = "string"
          required = true
        }
        field {
          name     = "user_id"
          type     = "string"
          required = true
        }
        field {
          name     = "geometry"
          type     = "binary"
          required = true
        }
        field {
          name     = "area_ha"
          type     = "double"
          required = true
        }
        field {
          name     = "xmin"
          type     = "double"
          required = true
        }
        field {
          name     = "ymin"
          type     = "double"
          required = true
        }
        field {
          name     = "xmax"
          type     = "double"
          required = true
        }
        field {
          name     = "ymax"
          type     = "double"
          required = true
        }
        field {
          name     = "s2_cell"
          type     = "long"
          required = true
        }
        field {
          name     = "updated_at"
          type     = "timestamptz"
          required = true
        }
      }
    }
  }

  # schema changes go through PyIceberg; replacing the table would delete its data
  lifecycle {
    prevent_destroy = true
    ignore_changes  = [metadata]
  }
}

# Index of each custom AOI's S2 cell, so the API reads and writes by id within one
# partition of custom_aois. Maintained by the API's custom AOI repository.
resource "aws_s3tables_table" "custom_aoi_cells" {
  name             = "custom_aoi_cells"
  namespace        = aws_s3tables_namespace.custom.namespace
  table_bucket_arn = aws_s3tables_table_bucket.tables.arn
  format           = "ICEBERG"

  metadata {
    iceberg {
      schema {
        field {
          name     = "aoi_id"
          type     = "string"
          required = true
        }
        field {
          name     = "s2_cell"
          type     = "long"
          required = true
        }
      }
    }
  }

  # schema changes go through PyIceberg; replacing the table would delete its data
  lifecycle {
    prevent_destroy = true
    ignore_changes  = [metadata]
  }
}

resource "aws_iam_policy" "ecs_task_analysis" {
  name   = "ECSTaskAnalysisAccess${local.name_suffix}"
  path   = "/"
  policy = data.aws_iam_policy_document.ecs_task_analysis_access.json
}

# Attach the new policy to the ECS Task Execution Role created by the module
resource "aws_iam_role_policy_attachment" "ecs_task_analysis" {
  role       = module.gnw_ecs_cluster.task_exec_iam_role_name # This references the role created by the ECS module
  policy_arn = aws_iam_policy.ecs_task_analysis.arn
}
