output "lambda_function_arns" {
  description = "Map of Option 2 Lambda function ARNs (populated once lambda_image_uri is set)"
  value       = { for k, fn in aws_lambda_function.stage : k => fn.arn }
}

output "lambda_exec_role_arn" {
  description = "Least-privilege single-region Lambda execution IAM role ARN"
  value       = aws_iam_role.lambda_exec.arn
}

output "state_machine_arn" {
  description = "Step Functions Distributed Map state machine ARN (populated once lambda_image_uri is set)"
  value       = length(aws_sfn_state_machine.pipeline) > 0 ? aws_sfn_state_machine.pipeline[0].arn : null
}

output "resource_group_name" {
  description = "AWS Resource Group name grouping all tagged project services"
  value       = aws_resourcegroups_group.project.name
}

output "hitl_api_url" {
  description = "HTTPS URL for the IAM-authenticated Web HITL Dashboard & Progress API (null unless enable_hitl_api_gateway = true and lambda_image_uri is set)"
  value       = length(aws_apigatewayv2_api.hitl) > 0 ? aws_apigatewayv2_api.hitl[0].api_endpoint : null
}
