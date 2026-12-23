output "vpc_id" {
  description = "Isolated VPC ID"
  value       = aws_vpc.main.id
}

output "private_subnet_ids" {
  description = "Isolated private subnet IDs for Lambda attachment"
  value       = aws_subnet.private[*].id
}

output "lambda_security_group_id" {
  description = "Security Group ID for Option 2 VPC-attached Lambdas"
  value       = aws_security_group.lambda.id
}
