locals {
  enable_mwaa_passrole = var.mwaa_execution_role_name != ""
}

# ------------------------------------------------------------------------------
# IAM
# ------------------------------------------------------------------------------
# The ECS task role and execution role (var.task_role_arn / var.execution_role_arn)
# are provisioned externally, outside this module, and already carry the
# CloudWatch-logging and OpenSearch-collection-access permissions sweepers needs
# (see NASA-PDS/registry-sweepers#340 for why this module no longer creates its
# own roles/policies the way it used to).
#
# Only the MWAA pass-role policy remains here: it is sweepers-specific (lets the
# MWAA execution role launch sweepers' ECS tasks) and has no external equivalent.
resource "aws_iam_policy" "mwaa_ecs_passrole_policy" {
  count = local.enable_mwaa_passrole ? 1 : 0
  name  = "pds-registry-sweeper-mwaa-ecs-passrole-policy${local.name_suffix}"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          var.task_role_arn,
          var.execution_role_arn,
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "mwaa_ecs_passrole" {
  count      = local.enable_mwaa_passrole ? 1 : 0
  role       = var.mwaa_execution_role_name
  policy_arn = aws_iam_policy.mwaa_ecs_passrole_policy[0].arn
}
