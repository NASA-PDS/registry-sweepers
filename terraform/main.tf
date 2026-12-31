# ==============================================================================
# main.tf
# ==============================================================================

# ------------------------------------------------------------------------------
# Data sources
# ------------------------------------------------------------------------------
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {

  tags = {
    cicd      = "iac"
    project   = "pds-registry-sweepers"
    component = "registry"
    managedby = var.managedby
    venue     = var.venue
    tenant    = "en"
  }

  # Appended to suffixable resource names below. Empty when var.name_suffix is
  # unset (the default), so each name keeps exactly its original, unsuffixed form.
  name_suffix = var.name_suffix != "" ? "-${var.name_suffix}" : ""
}

# ------------------------------------------------------------------------------
# ECR Repository
# ------------------------------------------------------------------------------
# TL: commented out as the repository already exsits and we don't want to loose of the same image in it
resource "aws_ecr_repository" "registry_sweepers" {
  count                = 0
  name                 = "pds-registry-sweepers"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = false
  }

  encryption_configuration {
    encryption_type = "AES256"
  }

  tags = local.tags

}


# ------------------------------------------------------------------------------
# CloudWatch Log Groups (one per node)
# ------------------------------------------------------------------------------
resource "aws_cloudwatch_log_group" "registry_sweepers" {
  for_each = var.nodes

  name              = "/pds/ecs/pds-registry-sweepers-${each.key}-task${local.name_suffix}"
  retention_in_days = 90

  tags = local.tags
}

# ------------------------------------------------------------------------------
# ECS Task Definitions (one per node)
# task_role_arn / execution_role_arn are externally-provisioned roles passed in
# as variables; see iam.tf for the MWAA pass-role policy, the only IAM resource
# this module still creates.
# ------------------------------------------------------------------------------
resource "aws_ecs_task_definition" "registry_sweepers" {
  for_each = var.nodes

  family                   = "pds-registry-sweepers-${each.key}${local.name_suffix}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  task_role_arn            = var.task_role_arn
  execution_role_arn       = var.execution_role_arn

  runtime_platform {
    cpu_architecture        = "X86_64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([
    {
      name      = "pds-registry-sweepers-${each.key}-container"
      image     = var.image_uri
      cpu       = 0
      essential = true
      command   = each.value.additional_args != null ? [each.value.additional_args] : null

      portMappings   = []
      mountPoints    = []
      volumesFrom    = []
      systemControls = []

      environment = [
        {
          name  = "PROV_ENDPOINT"
          value = var.aoss_endpoint
        },
        {
          name  = "MULTITENANCY_NODE_ID"
          value = each.key
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.registry_sweepers[each.key].name
          "awslogs-region"        = data.aws_region.current.name
          "awslogs-stream-prefix" = "ecs"
        }
      }

      healthCheck = {
        command     = ["CMD-SHELL", "date || exit 1"]
        interval    = 60
        timeout     = 5
        retries     = 3
        startPeriod = 300
      }
    }
  ])

  tags = local.tags
}
