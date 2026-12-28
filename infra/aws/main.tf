variable "step_role" { type = string }
variable "lambda_role" { type = string }
variable "glue_role" { type = string }
variable "sns_topic_arn" {
  type    = string
  default = ""
}

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0, < 7.0"
    }
  }
  backend "s3" {}
}

variable "pipeline_config_json" { type = string }
variable "image_uri" { type = string }
variable "lambda_handler_prefix" {
  type    = string
  default = "bifrost.motor.executores.lambda."
}
variable "runtime_zip_path" { type = string }
variable "glue_script_path" { type = string }
variable "config_key" { type = string }
variable "subnet_id" { type = string }
variable "security_group_id" { type = string }
variable "glue_network_connection" { type = string }
variable "glue_bigquery_connection" { type = string }

locals {
  config        = jsondecode(var.pipeline_config_json)
  pipeline_id   = local.config.pipeline_id
  environment   = local.config.environment
  slug          = replace(local.pipeline_id, "_", "-")
  prefix        = "bifrost/${local.environment}/${local.pipeline_id}"
  bucket        = local.config.storage.bucket
  assets_bucket = local.config.infrastructure.artifacts_bucket
  incremental   = local.config.execution_mode == "INCREMENTAL"
  sns_topic_arn = var.sns_topic_arn
}

provider "aws" {
  region = local.config.aws_region
}

data "aws_caller_identity" "current" {}
data "aws_iam_role" "glue_shared" { name = var.glue_role }
data "aws_iam_role" "lambda_shared" { name = local.environment == "dev" ? "${var.lambda_role}-dev" : var.lambda_role }
data "aws_iam_role" "step_functions_shared" { name = local.environment == "dev" ? "${var.step_role}-dev" : var.step_role }
data "aws_glue_connection" "network_shared" { id = "${data.aws_caller_identity.current.account_id}:${var.glue_network_connection}" }
data "aws_glue_connection" "bigquery_shared" { id = "${data.aws_caller_identity.current.account_id}:${var.glue_bigquery_connection}" }

resource "aws_ecr_repository" "runtime" {
  name                 = "bifrost-${local.slug}-runtime-${local.environment}"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration { scan_on_push = true }
  tags = { framework = "bifrost", pipeline = local.pipeline_id, environment = local.environment }
}

resource "aws_ecr_repository_policy" "lambda_runtime" {
  repository = aws_ecr_repository.runtime.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "LambdaECRImageRetrievalPolicy"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
      Condition = {
        ArnLike = {
          "aws:SourceArn" = "arn:aws:lambda:${local.config.aws_region}:${data.aws_caller_identity.current.account_id}:function:bifrost-${local.slug}-*-${local.environment}"
        }
      }
    }]
  })
}

resource "aws_s3_object" "glue_script" {
  bucket = local.assets_bucket
  key    = "bifrost/${local.environment}/${local.pipeline_id}/glue_entry.py"
  source = var.glue_script_path
  etag   = filemd5(var.glue_script_path)
}

resource "aws_s3_object" "runtime_zip" {
  bucket = local.assets_bucket
  key    = "bifrost/${local.environment}/${local.pipeline_id}/runtime.zip"
  source = var.runtime_zip_path
  etag   = filemd5(var.runtime_zip_path)
}

resource "aws_lambda_function" "extract" {
  depends_on = [aws_ecr_repository_policy.lambda_runtime]

  count         = local.incremental ? 1 : 0
  function_name = "bifrost-${local.slug}-extract-incremental-${local.environment}"
  role          = data.aws_iam_role.lambda_shared.arn
  package_type  = "Image"
  image_uri     = var.image_uri
  image_config { command = ["${var.lambda_handler_prefix}extract.lambda_handler"] }
  timeout     = 900
  memory_size = 512
  ephemeral_storage { size = 2048 }
  vpc_config {
    subnet_ids         = [var.subnet_id]
    security_group_ids = [var.security_group_id]
  }
  environment { variables = { CONFIG_BUCKET = local.bucket, CONFIG_KEY = var.config_key, SNS_ARN = local.sns_topic_arn } }
  tags = { framework = "bifrost", pipeline = local.pipeline_id, environment = local.environment }
}

resource "aws_lambda_function" "load" {
  depends_on = [aws_ecr_repository_policy.lambda_runtime]

  count         = local.incremental ? 1 : 0
  function_name = "bifrost-${local.slug}-load-incremental-${local.environment}"
  role          = data.aws_iam_role.lambda_shared.arn
  package_type  = "Image"
  image_uri     = var.image_uri
  image_config { command = ["${var.lambda_handler_prefix}load.lambda_handler"] }
  timeout     = 900
  memory_size = 512
  ephemeral_storage { size = 2048 }
  vpc_config {
    subnet_ids         = [var.subnet_id]
    security_group_ids = [var.security_group_id]
  }
  environment { variables = { CONFIG_BUCKET = local.bucket, CONFIG_KEY = var.config_key, SNS_ARN = local.sns_topic_arn } }
  tags = { framework = "bifrost", pipeline = local.pipeline_id, environment = local.environment }
}

resource "aws_lambda_function" "control" {
  depends_on = [aws_ecr_repository_policy.lambda_runtime]

  function_name = "bifrost-${local.slug}-pipeline-control-${local.environment}"
  role          = data.aws_iam_role.lambda_shared.arn
  package_type  = "Image"
  image_uri     = var.image_uri
  image_config { command = ["${var.lambda_handler_prefix}control.lambda_handler"] }
  timeout     = 120
  memory_size = 512
  vpc_config {
    subnet_ids         = [var.subnet_id]
    security_group_ids = [var.security_group_id]
  }
  environment { variables = { CONFIG_BUCKET = local.bucket, CONFIG_KEY = var.config_key, SNS_ARN = local.sns_topic_arn } }
  tags = { framework = "bifrost", pipeline = local.pipeline_id, environment = local.environment }
}

resource "aws_glue_job" "full" {
  name              = "bifrost-${local.slug}-full-${local.environment}"
  role_arn          = data.aws_iam_role.glue_shared.arn
  glue_version      = "4.0"
  worker_type       = try(local.config.full.worker_type, "G.1X")
  number_of_workers = 3
  timeout           = try(local.config.full.timeout_minutes, 120)
  max_retries       = 0
  connections       = [var.glue_network_connection, var.glue_bigquery_connection]
  command {
    name            = "glueetl"
    script_location = "s3://${local.assets_bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }
  default_arguments = merge({
    "--config-bucket"             = local.bucket
    "--config-key"                = var.config_key
    "--extra-py-files"            = "s3://${local.assets_bucket}/${aws_s3_object.runtime_zip.key}"
    "--additional-python-modules" = "psycopg2-binary==2.9.10,PyMySQL==1.1.1,google-cloud-bigquery==3.25.0,pyarrow==19.0.1,urllib3==1.26.18"
    "--job-bookmark-option"       = "job-bookmark-disable"
  }, local.sns_topic_arn == "" ? {} : { "--SNS_ARN" = local.sns_topic_arn })
  tags = { framework = "bifrost", pipeline = local.pipeline_id, environment = local.environment }
}

resource "aws_sfn_state_machine" "pipeline" {
  name     = "bifrost-${local.slug}-flow-${local.environment}"
  role_arn = data.aws_iam_role.step_functions_shared.arn
  definition = jsonencode({
    StartAt = "Planejar"
    States = {
      Planejar = {
        Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
        Parameters = { FunctionName = aws_lambda_function.control.arn, "Payload.$" = "$" }
        OutputPath = "$.Payload", Next = "Pipelines"
      }
      Pipelines = {
        Type = "Map", ItemsPath = "$.pipelines", MaxConcurrency = 1, End = true
        ItemProcessor = {
          ProcessorConfig = { Mode = "INLINE" }
          StartAt         = "Modo"
          States = {
            Modo = { Type = "Choice", Choices = [{ Variable = "$.mode", StringEquals = "FULL", Next = "Full" }], Default = "Tabelas" }
            Full = {
              Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "reserve_full", "pipeline_id.$" = "$.pipeline_id", "state_machine_execution_arn.$" = "$$.Execution.Id" } }
              OutputPath = "$.Payload", Next = "ReservaFull"
            }
            ReservaFull  = { Type = "Choice", Choices = [{ Variable = "$.reserved", BooleanEquals = true, Next = "AdquirirFull" }], Default = "FullIgnorado" }
            FullIgnorado = { Type = "Pass", Result = { status = "SKIPPED" }, End = true }
            AdquirirFull = {
              Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "acquire_full", "pipeline_id.$" = "$.pipeline_id", "environment.$" = "$.environment", "full_request_id.$" = "$.full_request_id", "glue_job.$" = "$.glue_job" } }
              OutputPath = "$.Payload", Next = "LockFullDisponivel"
              Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "LiberarFullFalho" }]
            }
            LockFullDisponivel = { Type = "Choice", Choices = [{ Variable = "$.ready", BooleanEquals = true, Next = "ExecutarFull" }], Default = "EsperarIncremental" }
            EsperarIncremental = { Type = "Wait", Seconds = 20, Next = "AdquirirFull" }
            ExecutarFull = {
              Type       = "Task", Resource = "arn:aws:states:::aws-sdk:glue:startJobRun"
              Parameters = { "JobName.$" = "$.glue_job", Arguments = { "--full-request-id.$" = "$.full_request_id" } }
              ResultPath = "$.glue_result", Next = "AguardarFull"
              Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "LiberarFullFalho" }]
            }
            AguardarFull = { Type = "Wait", Seconds = 20, Next = "ConsultarFull" }
            ConsultarFull = {
              Type       = "Task", Resource = "arn:aws:states:::aws-sdk:glue:getJobRun"
              Parameters = { "JobName.$" = "$.glue_job", "RunId.$" = "$.glue_result.JobRunId" }
              ResultPath = "$.glue_status", Next = "EstadoFull"
              Retry = [{
                ErrorEquals     = ["Glue.InternalServiceException", "Glue.OperationTimeoutException"]
                IntervalSeconds = 5, BackoffRate = 2, MaxAttempts = 3
              }]
              Catch = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "ConsultaFullIndeterminada" }]
            }
            EstadoFull = {
              Type = "Choice"
              Choices = [
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "SUCCEEDED", Next = "LiberarFull" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "FAILED", Next = "LiberarFullFalho" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "TIMEOUT", Next = "LiberarFullFalho" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "STOPPED", Next = "LiberarFullFalho" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "ERROR", Next = "LiberarFullFalho" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "EXPIRED", Next = "LiberarFullFalho" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "STARTING", Next = "AguardarFull" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "RUNNING", Next = "AguardarFull" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "WAITING", Next = "AguardarFull" },
                { Variable = "$.glue_status.JobRun.JobRunState", StringEquals = "STOPPING", Next = "AguardarFull" }
              ]
              Default = "ConsultaFullIndeterminada"
            }
            ConsultaFullIndeterminada = {
              Type = "Pass", Next = "NotificarFullIndeterminado"
            }
            NotificarFullIndeterminado = {
              Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "notify_full_failure", "execution.$" = "$$.Execution.Id", "state.$" = "$", status = "INDETERMINADO" } }
              ResultPath = null, Next = "FullIndeterminado"
              Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = null, Next = "FullIndeterminado" }]
            }
            FullIndeterminado = {
              Type  = "Fail", Error = "GlueStatusUnknown"
              Cause = "Estado do Glue desconhecido; lock full preservado para impedir incremental concorrente."
            }
            LiberarFull = {
              Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "finish_full", "pipeline_id.$" = "$.pipeline_id", "environment.$" = "$.environment", "full_request_id.$" = "$.full_request_id" } }
              ResultPath = "$.full_finish", Next = "ResultadoFull"
              Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "NotificarFullFalho" }]
            }
            ResultadoFull = {
              Type    = "Choice"
              Choices = [{ Variable = "$.full_finish.Payload.status", StringEquals = "SUCCESS", Next = "FullConcluido" }]
              Default = "NotificarFullFalho"
            }
            FullConcluido = { Type = "Succeed", OutputPath = "$.full_finish.Payload" }
            LiberarFullFalho = {
              Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "finish_full", "pipeline_id.$" = "$.pipeline_id", "environment.$" = "$.environment", "full_request_id.$" = "$.full_request_id" } }
              ResultPath = "$.full_finish", Next = "NotificarFullFalho"
              Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.release_error", Next = "NotificarFullFalho" }]
            }
            NotificarFullFalho = {
              Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "notify_full_failure", "execution.$" = "$$.Execution.Id", "state.$" = "$" } }
              ResultPath = null, Next = "FullFalhou"
              Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = null, Next = "FullFalhou" }]
            }
            FullFalhou = { Type = "Fail", Error = "FullFailed" }
            Tabelas = {
              Type  = "Map", ItemsPath = "$.tables", MaxConcurrency = 8, ResultPath = "$.results", Next = "ConcluirIncremental"
              Catch = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "FalhaIncremental" }]
              ItemProcessor = {
                ProcessorConfig = { Mode = "INLINE" }
                StartAt         = "Extrair"
                States = {
                  Extrair = {
                    Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
                    Parameters = { FunctionName = try(aws_lambda_function.extract[0].arn, aws_lambda_function.control.arn), "Payload.$" = "$" }
                    ResultPath = "$.extracao", Next = "Carregar"
                    Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.erro", Next = "ErroExtracao" }]
                  }
                  Carregar = {
                    Type       = "Task", Resource = "arn:aws:states:::lambda:invoke"
                    Parameters = { FunctionName = try(aws_lambda_function.load[0].arn, aws_lambda_function.control.arn), "Payload.$" = "$.extracao.Payload" }
                    ResultPath = "$.carga", Next = "CargaConcluida"
                    Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.erro", Next = "ErroCarga" }]
                  }
                  CargaConcluida = { Type = "Pass", Parameters = { status = "SUCCESS", "table.$" = "$.table", "execution_id.$" = "$.execution_id", "result.$" = "$.carga.Payload" }, End = true }
                  ErroExtracao   = { Type = "Pass", Parameters = { status = "FAILED", stage = "EXTRACT", "table.$" = "$.table", "execution_id.$" = "$.execution_id", "error.$" = "$.erro" }, End = true }
                  ErroCarga      = { Type = "Pass", Parameters = { status = "FAILED", stage = "LOAD", "table.$" = "$.table", "execution_id.$" = "$.execution_id", "error.$" = "$.erro" }, End = true }
                }
              }
            }
            ConcluirIncremental  = { Type = "Task", Resource = "arn:aws:states:::lambda:invoke", Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "finish", "pipeline_id.$" = "$.pipeline_id", "environment.$" = "$.environment", "owner_execution_id.$" = "$.owner_execution_id", "run_started_at.$" = "$.run_started_at", "scheduled_at.$" = "$.scheduled_at", "skipped_permissions.$" = "$.skipped_permissions", "waiting_full.$" = "$.waiting_full", "results.$" = "$.results", succeeded = true } }, OutputPath = "$.Payload", Next = "ResultadoIncremental" }
            ResultadoIncremental = { Type = "Choice", Choices = [{ Variable = "$.status", StringEquals = "SUCCESS", Next = "IncrementalConcluido" }], Default = "Falhar" }
            IncrementalConcluido = { Type = "Succeed" }
            FalhaIncremental     = { Type = "Task", Resource = "arn:aws:states:::lambda:invoke", Parameters = { FunctionName = aws_lambda_function.control.arn, Payload = { action = "finish", "pipeline_id.$" = "$.pipeline_id", "environment.$" = "$.environment", "owner_execution_id.$" = "$.owner_execution_id", "run_started_at.$" = "$.run_started_at", "scheduled_at.$" = "$.scheduled_at", "skipped_permissions.$" = "$.skipped_permissions", "waiting_full.$" = "$.waiting_full", "failure.$" = "$.failure", succeeded = false } }, Next = "Falhar" }
            Falhar               = { Type = "Fail", Error = "IncrementalFailed" }
          }
        }
      }
    }
  })
  tags = { framework = "bifrost", pipeline = local.pipeline_id, environment = local.environment }
}

output "ecr_repository_url" { value = aws_ecr_repository.runtime.repository_url }
output "state_machine_arn" { value = aws_sfn_state_machine.pipeline.arn }
output "glue_job_name" { value = aws_glue_job.full.name }
