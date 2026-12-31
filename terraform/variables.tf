# ------------------------------------------------------------------------------
# Variables
# ------------------------------------------------------------------------------

variable "venue" {
  type        = string
  description = "Deployment venue (e.g. prod, uat)"
}

variable "managedby" {
  type        = string
  description = "Person or system doing the deployment."
}

variable "aws_region" {
  type        = string
  description = "AWS Region of the deployment."
}

variable "aoss_endpoint" {
  type        = string
  description = "Registry AOSS endpoint url"
}

variable "aoss_collection_id" {
  type        = string
  description = "Registry AOSS collection ID"
}

variable "image_uri" {
  type        = string
  description = "registry-sweepers ECR image URI"
}

variable "mwaa_execution_role_name" {
  type        = string
  description = "Name of the MWAA execution role that needs iam:PassRole to launch ECS tasks"
  default     = ""
}

variable "task_role_arn" {
  type        = string
  description = "ARN of the pre-existing ECS task role to run the sweepers under. Provisioned externally, outside this module; see ../../registry/terraform/applications/data.tf for the equivalent pattern."
}

variable "execution_role_arn" {
  type        = string
  description = "ARN of the pre-existing ECS task execution role to run the sweepers under. Provisioned externally, outside this module."
}

variable "nodes" {
  type = map(object({
    cpu             = number
    memory          = number
    additional_args = optional(string)
  }))
  description = "Map of node IDs to their ECS resource allocations. Optional 'ecs_task_cmd' overrides the container command."
}

variable "name_suffix" {
  type        = string
  description = "Optional suffix appended to this module's resource names (e.g. the MWAA pass-role policy, log groups, task family) so an independent deployment can run alongside the nominal one without name collisions. Empty by default, meaning no suffix: each name keeps exactly its original form."
  default     = ""
}
