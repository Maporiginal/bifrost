terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}
variable "ambiente" {
  type = string
  validation {
    condition     = contains(["dev", "prod"], var.ambiente)
    error_message = "Use dev ou prod."
  }
}
variable "bucket_candidatos" { type = string }
variable "bucket_codigo" { type = string }
variable "papel_publicador" { type = string }
variable "vpc_id" { type = string }
variable "subnets" { type = list(string) }
variable "security_groups" { type = list(string) }
variable "configuracao" {
  description = "Somente referências externas e parâmetros não sensíveis do motor."
  type        = map(string)
  validation {
    condition     = alltrue([for nome in keys(var.configuracao) : can(regex("^(AWS_(VPC_ID|SUBNET_ID|SECURITY_GROUP_ID)_|GLUE_|DATA_BUCKET_|STATE_BUCKET$|TF_VAR_|SOURCE_CATALOG$|CONTROL_|BQ_)", nome))])
    error_message = "Use apenas parâmetros do motor."
  }
}
data "aws_caller_identity" "atual" {}
locals {
  nome    = "bifrost-publicador-${var.ambiente}"
  arquivo = "${path.module}/../../dist/publicador.zip"
}
resource "aws_s3_object" "codigo" {
  bucket      = var.bucket_codigo
  key         = "bifrost/publicador/${filesha256(local.arquivo)}.zip"
  source      = local.arquivo
  source_hash = filesha256(local.arquivo)
  lifecycle { create_before_destroy = true }
}
resource "aws_cloudwatch_log_group" "publicador" {
  name              = "/aws/codebuild/${local.nome}"
  retention_in_days = 30
}
resource "aws_codebuild_project" "publicador" {
  name                   = local.nome
  service_role           = var.papel_publicador
  build_timeout          = 480
  concurrent_build_limit = 1
  artifacts { type = "NO_ARTIFACTS" }
  source {
    type      = "S3"
    location  = "${var.bucket_codigo}/${aws_s3_object.codigo.key}"
    buildspec = "buildspec.yml"
  }
  environment {
    type            = "LINUX_CONTAINER"
    compute_type    = "BUILD_GENERAL1_MEDIUM"
    image           = "aws/codebuild/standard:7.0"
    privileged_mode = true
    dynamic "environment_variable" {
      for_each = merge(var.configuracao, {
        AWS_ACCOUNT_ID = data.aws_caller_identity.atual.account_id
        BIFROST_ENV    = var.ambiente
        BIFROST_BUCKET = var.bucket_candidatos
      })
      content {
        name  = environment_variable.key
        value = environment_variable.value
      }
    }
  }
  vpc_config {
    vpc_id             = var.vpc_id
    subnets            = var.subnets
    security_group_ids = var.security_groups
  }
  logs_config {
    cloudwatch_logs {
      status     = "ENABLED"
      group_name = aws_cloudwatch_log_group.publicador.name
    }
  }
}

variable "topico_resultado" {
  type    = string
  default = ""
}
resource "aws_cloudwatch_event_rule" "resultado" {
  count = var.topico_resultado == "" ? 0 : 1
  name  = "${local.nome}-resultado"
  event_pattern = jsonencode({
    source        = ["aws.codebuild"]
    "detail-type" = ["CodeBuild Build State Change"]
    detail = {
      "project-name" = [local.nome]
      "build-status" = ["SUCCEEDED", "FAILED", "FAULT", "STOPPED", "TIMED_OUT"]
    }
  })
}
resource "aws_cloudwatch_event_target" "resultado" {
  count = var.topico_resultado == "" ? 0 : 1
  rule  = aws_cloudwatch_event_rule.resultado[0].name
  arn   = var.topico_resultado
  input_transformer {
    input_paths = {
      id     = "$.detail.build-id"
      status = "$.detail.build-status"
    }
    input_template = "\"[Bifrost] Publicação <id> — <status>\""
  }
}
