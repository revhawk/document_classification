# Module: Option 2 Compute & Orchestration
# - Strict single-region IAM roles (explicitly DENYING cross-region inference profiles & foreign regions)
# - 5 ARM64 Lambda Container Functions (from the single ECR image via `image_config.command`)
# - Step Functions Distributed Map State Machine loaded directly from `step_functions/remediation_workflow.asl.json`
# - AWS Resource Group matching `Project` + `Stage` tags for unified visibility in the AWS Console

locals {
  deploy_lambdas = var.lambda_image_uri != ""

  lambda_specs = {
    triage_extract = {
      name        = "${var.name_prefix}-triage-extract"
      command     = ["lambdas.handlers.triage_extract_handler"]
      memory_size = 1024
      timeout     = 120
      description = "Option 2 Stage 1: Read-only multi-format triage, SHA-256 dedup, deterministic entities & JSON sidecars"
    }
    ocr = {
      name        = "${var.name_prefix}-ocr"
      command     = ["lambdas.handlers.ocr_handler"]
      memory_size = 1024
      timeout     = 180
      description = "Option 2 Stage 2: Conditional single-region OCR for scanned PDFs only"
    }
    classify = {
      name        = "${var.name_prefix}-classify"
      command     = ["lambdas.handlers.classify_handler"]
      memory_size = 1024
      timeout     = 180
      description = "Option 2 Stage 3: Stage-0 rules + single-pass Bedrock Converse + entity-weighted confidence"
    }
    export_excel = {
      name        = "${var.name_prefix}-export-excel"
      command     = ["lambdas.handlers.export_excel_handler"]
      memory_size = 2048
      timeout     = 300
      description = "Option 2 Stage 4: Export final approved OpenText Excel manifest, Cochran sample & overall_progress.json"
    }
    hitl_api = {
      name        = "${var.name_prefix}-hitl-api"
      command     = ["lambdas.handlers.hitl_api_handler"]
      memory_size = 512
      timeout     = 30
      description = "Option 2 Web HITL Review & Live Per-Lambda Progress API"
    }
  }
}

# ==============================================================================
# 1. Least-Privilege Lambda Execution IAM Role (Strict UK/Ireland Locality)
# ==============================================================================

resource "aws_iam_role" "lambda_exec" {
  name = "${var.name_prefix}-lambda-exec-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "lambda_pipeline" {
  name = "${var.name_prefix}-lambda-pipeline-policy"
  role = aws_iam_role.lambda_exec.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadOnlySourceBucket"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.source_bucket_arn,
          "${var.source_bucket_arn}/*"
        ]
      },
      {
        Sid    = "ReadWriteWorkBucketSidecarsProgressExports"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.work_bucket_arn,
          "${var.work_bucket_arn}/*"
        ]
      },
      {
        Sid    = "DynamoDBLedgerAndGSIs"
        Effect = "Allow"
        Action = [
          "dynamodb:BatchWriteItem",
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:Query",
          "dynamodb:Scan",
          "dynamodb:UpdateItem"
        ]
        Resource = [
          var.dynamodb_table_arn,
          "${var.dynamodb_table_arn}/index/*"
        ]
      },
      {
        Sid    = "SingleRegionNativeBedrockOnDemandOnly"
        Effect = "Allow"
        Action = [
          "bedrock:InvokeModel",
          "bedrock:Converse",
          "bedrock:GetFoundationModel",
          "bedrock:ListFoundationModels"
        ]
        Resource = "arn:aws:bedrock:${var.aws_region}::foundation-model/*"
        Condition = {
          StringEquals = {
            "aws:RequestedRegion" = var.aws_region
          }
        }
      },
      {
        Sid    = "DenyCrossRegionBedrockProfilesAndForeignRegions"
        Effect = "Deny"
        Action = [
          "bedrock:*",
          "textract:*"
        ]
        Resource = "*"
        Condition = {
          StringNotEquals = {
            "aws:RequestedRegion" = var.aws_region
          }
        }
      },
      {
        Sid    = "DenyAllBedrockInferenceProfilesAndPromptRouters"
        Effect = "Deny"
        Action = [
          "bedrock:InvokeModel",
          "bedrock:InvokeModelWithResponseStream",
          "bedrock:Converse",
          "bedrock:ConverseStream"
        ]
        Resource = [
          "arn:aws:bedrock:*:*:inference-profile/*",
          "arn:aws:bedrock:*:*:application-inference-profile/*",
          "arn:aws:bedrock:*:*:default-prompt-router/*",
          "arn:aws:bedrock:*:*:prompt-router/*"
        ]
      },
      {
        Sid      = "SingleRegionTextractOCR"
        Effect   = "Allow"
        Action   = ["textract:DetectDocumentText"]
        Resource = "*"
        Condition = {
          StringEquals = {
            "aws:RequestedRegion" = var.aws_region
          }
        }
      },
      {
        Sid    = "CloudWatchLogsScopedToProject"
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:${var.aws_region}:${var.account_id}:log-group:/aws/lambda/${var.name_prefix}-*:*"
      },
      {
        Sid    = "XRayActiveTracing"
        Effect = "Allow"
        Action = [
          "xray:PutTraceSegments",
          "xray:PutTelemetryRecords"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_iam_role_policy" "lambda_kms" {
  count = var.kms_key_arn != null ? 1 : 0
  name  = "${var.name_prefix}-lambda-kms-policy"
  role  = aws_iam_role.lambda_exec.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "AllowProjectCMK"
      Effect = "Allow"
      Action = [
        "kms:Decrypt",
        "kms:Encrypt",
        "kms:GenerateDataKey",
        "kms:DescribeKey"
      ]
      Resource = var.kms_key_arn
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_vpc_access" {
  count      = length(var.subnet_ids) > 0 ? 1 : 0
  role       = aws_iam_role.lambda_exec.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
}

# ==============================================================================
# 2. CloudWatch Log Groups & 5 ARM64 Lambda Container Functions
# ==============================================================================

resource "aws_cloudwatch_log_group" "lambda" {
  for_each = local.lambda_specs

  name              = "/aws/lambda/${each.value.name}"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.kms_key_arn
}

resource "aws_lambda_function" "stage" {
  for_each = local.deploy_lambdas ? local.lambda_specs : {}

  function_name = each.value.name
  description   = each.value.description
  role          = aws_iam_role.lambda_exec.arn
  package_type  = "Image"
  image_uri     = var.lambda_image_uri
  architectures = ["arm64"]
  memory_size   = each.value.memory_size
  timeout       = each.value.timeout

  image_config {
    command = each.value.command
  }

  environment {
    variables = {
      WORK_S3_BUCKET            = var.work_bucket_name
      DYNAMODB_TABLE            = var.dynamodb_table_name
      BEDROCK_MODEL_ID          = var.bedrock_model_id
      CATALOG_PATH              = "routing.catalog.yaml"
      AWS_EC2_METADATA_DISABLED = "true"
      LANGSMITH_TRACING         = "false"
      LANGCHAIN_TRACING_V2      = "false"
    }
  }

  dynamic "vpc_config" {
    for_each = length(var.subnet_ids) > 0 ? [1] : []
    content {
      subnet_ids         = var.subnet_ids
      security_group_ids = var.security_group_ids
    }
  }

  tracing_config {
    mode = "Active"
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda,
    aws_iam_role_policy.lambda_pipeline,
  ]
}

# ==============================================================================
# 3. Step Functions Distributed Map State Machine (1:1 with remediation_workflow.asl.json)
# ==============================================================================

resource "aws_cloudwatch_log_group" "sfn" {
  name              = "/aws/vendedlogs/states/${var.name_prefix}-pipeline"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.kms_key_arn
}

resource "aws_iam_role" "sfn_exec" {
  name = "${var.name_prefix}-sfn-exec-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "states.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "sfn_pipeline" {
  count = local.deploy_lambdas ? 1 : 0
  name  = "${var.name_prefix}-sfn-pipeline-policy"
  role  = aws_iam_role.sfn_exec.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "InvokeOption2StageLambdas"
        Effect = "Allow"
        Action = ["lambda:InvokeFunction"]
        Resource = [
          aws_lambda_function.stage["triage_extract"].arn,
          aws_lambda_function.stage["ocr"].arn,
          aws_lambda_function.stage["classify"].arn,
          aws_lambda_function.stage["export_excel"].arn,
        ]
      },
      {
        Sid      = "ListReadOnlySourceBucketForItemReader"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = [var.source_bucket_arn]
      },
      {
        Sid      = "WriteDistributedMapResults"
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = ["${var.work_bucket_arn}/step-functions-results/*"]
      },
      {
        Sid    = "DistributedMapChildExecutions"
        Effect = "Allow"
        Action = [
          "states:StartExecution",
          "states:DescribeExecution",
          "states:StopExecution"
        ]
        Resource = [
          "arn:aws:states:${var.aws_region}:${var.account_id}:stateMachine:${var.name_prefix}-workflow",
          "arn:aws:states:${var.aws_region}:${var.account_id}:execution:${var.name_prefix}-workflow:*"
        ]
      },
      {
        Sid    = "StepFunctionsCloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogDelivery",
          "logs:GetLogDelivery",
          "logs:UpdateLogDelivery",
          "logs:DeleteLogDelivery",
          "logs:ListLogDeliveries",
          "logs:PutResourcePolicy",
          "logs:DescribeResourcePolicies",
          "logs:DescribeLogGroups"
        ]
        Resource = "*"
      },
      {
        Sid    = "StepFunctionsXRay"
        Effect = "Allow"
        Action = [
          "xray:PutTraceSegments",
          "xray:PutTelemetryRecords",
          "xray:GetSamplingRules",
          "xray:GetSamplingTargets"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_sfn_state_machine" "pipeline" {
  count    = local.deploy_lambdas ? 1 : 0
  name     = "${var.name_prefix}-workflow"
  role_arn = aws_iam_role.sfn_exec.arn

  definition = templatefile(var.asl_template_path, {
    TriageExtractLambdaArn = aws_lambda_function.stage["triage_extract"].arn
    OcrLambdaArn           = aws_lambda_function.stage["ocr"].arn
    ClassifyLambdaArn      = aws_lambda_function.stage["classify"].arn
    ExportExcelLambdaArn   = aws_lambda_function.stage["export_excel"].arn
  })

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.sfn.arn}:*"
    include_execution_data = false
    level                  = "ERROR"
  }

  tracing_configuration {
    enabled = true
  }

  depends_on = [aws_iam_role_policy.sfn_pipeline]
}

# ==============================================================================
# 4. Optional Hardened HTTP API Gateway for Web HITL & Live Progress Dashboard
# ==============================================================================

resource "aws_cloudwatch_log_group" "hitl_api" {
  count             = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  name              = "/aws/apigateway/${var.name_prefix}-hitl"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.kms_key_arn
}

resource "aws_apigatewayv2_api" "hitl" {
  count         = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  name          = "${var.name_prefix}-hitl-api"
  protocol_type = "HTTP"
  description   = "Authenticated HTTPS endpoint for Option 2 Web HITL Dashboard & Live Progress API"
}

resource "aws_apigatewayv2_integration" "hitl_lambda" {
  count                  = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  api_id                 = aws_apigatewayv2_api.hitl[0].id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.stage["hitl_api"].invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_route" "hitl_default" {
  count              = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  api_id             = aws_apigatewayv2_api.hitl[0].id
  route_key          = "ANY /{proxy+}"
  authorization_type = "AWS_IAM"
  target             = "integrations/${aws_apigatewayv2_integration.hitl_lambda[0].id}"
}

resource "aws_apigatewayv2_route" "hitl_root" {
  count              = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  api_id             = aws_apigatewayv2_api.hitl[0].id
  route_key          = "GET /"
  authorization_type = "AWS_IAM"
  target             = "integrations/${aws_apigatewayv2_integration.hitl_lambda[0].id}"
}

resource "aws_apigatewayv2_stage" "hitl" {
  count       = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  api_id      = aws_apigatewayv2_api.hitl[0].id
  name        = "$default"
  auto_deploy = true

  default_route_settings {
    throttling_burst_limit = 50
    throttling_rate_limit  = 25
  }

  access_log_settings {
    destination_arn = aws_cloudwatch_log_group.hitl_api[0].arn
    format = jsonencode({
      requestId      = "$context.requestId"
      ip             = "$context.identity.sourceIp"
      requestTime    = "$context.requestTime"
      httpMethod     = "$context.httpMethod"
      routeKey       = "$context.routeKey"
      status         = "$context.status"
      responseLength = "$context.responseLength"
    })
  }
}

resource "aws_lambda_permission" "hitl_apigw" {
  count         = local.deploy_lambdas && var.enable_hitl_api_gateway ? 1 : 0
  statement_id  = "AllowExecutionFromAPIGateway"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.stage["hitl_api"].function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.hitl[0].execution_arn}/*/*"
}

# ==============================================================================
# 5. AWS Resource Group (Unified Service Visibility by Project + Stage Tags)
# ==============================================================================

resource "aws_resourcegroups_group" "project" {
  name        = "${var.name_prefix}-rg"
  description = "All ${var.app_name} (${var.stage}) resources in ${var.aws_region}"

  resource_query {
    query = jsonencode({
      ResourceTypeFilters = ["AWS::AllSupported"]
      TagFilters = [
        { Key = "Project", Values = [var.app_name] },
        { Key = "Stage", Values = [var.stage] }
      ]
    })
  }
}
