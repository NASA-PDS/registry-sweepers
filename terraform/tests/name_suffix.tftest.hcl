# Verifies that the optional name_suffix variable is backward compatible:
# empty (the default) must reproduce every existing resource name exactly,
# and a set suffix must change every suffixable name. task_role_arn/
# execution_role_arn are externally-provisioned (not suffixable at all, since
# this module no longer creates its own IAM roles — see
# NASA-PDS/registry-sweepers#340).

mock_provider "aws" {}

variables {
  venue               = "test"
  managedby           = "ci"
  aws_region          = "us-west-2"
  aoss_endpoint       = "https://example-aoss-endpoint.us-west-2.aoss.amazonaws.com"
  aoss_collection_id  = "example-collection-id"
  image_uri           = "example/registry-sweepers:latest"
  task_role_arn       = "arn:aws:iam::123456789012:role/example-ecs-task-role"
  execution_role_arn  = "arn:aws:iam::123456789012:role/example-ecs-execution-role"
  nodes = {
    en = {
      cpu    = 256
      memory = 512
    }
  }
}

run "empty_suffix_keeps_original_names" {
  command = plan

  variables {
    name_suffix = ""
  }

  assert {
    condition     = aws_cloudwatch_log_group.registry_sweepers["en"].name == "/pds/ecs/pds-registry-sweepers-en-task"
    error_message = "Empty name_suffix must keep the original log group name exactly"
  }

  assert {
    condition     = aws_ecs_task_definition.registry_sweepers["en"].family == "pds-registry-sweepers-en"
    error_message = "Empty name_suffix must keep the original task family name exactly"
  }

  assert {
    condition     = aws_ecs_task_definition.registry_sweepers["en"].task_role_arn == "arn:aws:iam::123456789012:role/example-ecs-task-role"
    error_message = "The externally-provisioned task role ARN must be passed through unchanged"
  }
}

run "set_suffix_changes_suffixable_names_only" {
  command = plan

  variables {
    name_suffix = "dev2"
  }

  assert {
    condition     = aws_cloudwatch_log_group.registry_sweepers["en"].name == "/pds/ecs/pds-registry-sweepers-en-task-dev2"
    error_message = "A set name_suffix must be appended to the log group name"
  }

  assert {
    condition     = aws_ecs_task_definition.registry_sweepers["en"].family == "pds-registry-sweepers-en-dev2"
    error_message = "A set name_suffix must be appended to the task family name"
  }

  assert {
    condition     = aws_ecs_task_definition.registry_sweepers["en"].task_role_arn == "arn:aws:iam::123456789012:role/example-ecs-task-role"
    error_message = "The externally-provisioned task role ARN is shared/not suffixable and must be unaffected by name_suffix"
  }
}
