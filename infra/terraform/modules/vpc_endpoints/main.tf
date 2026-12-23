# Module: 2-AZ Isolated Private VPC + Gateway & PrivateLink Interface VPC Endpoints
# Zero Internet Gateway and zero NAT Gateway: Lambda subnets have NO route to the public internet.
# Provisioned only when `enable_vpc_isolation = true` (Client VPC mode).

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = length(var.availability_zones) >= 2 ? var.availability_zones : slice(data.aws_availability_zones.available.names, 0, 2)

  interface_services = toset([
    "bedrock-runtime",
    "bedrock",
    "textract",
    "logs",
    "sts",
    "states",
    "ecr.api",
    "ecr.dkr",
  ])
}

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = "${var.name_prefix}-vpc"
  }
}

resource "aws_default_security_group" "default" {
  vpc_id = aws_vpc.main.id
  # Explicitly empty ingress & egress locks down the default VPC security group (CIS AWS / Trivy AVD-AWS-0104)
  tags = {
    Name = "${var.name_prefix}-default-sg-locked"
  }
}

resource "aws_subnet" "private" {
  count                   = length(var.private_subnet_cidrs)
  vpc_id                  = aws_vpc.main.id
  cidr_block              = var.private_subnet_cidrs[count.index]
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = false

  tags = {
    Name = "${var.name_prefix}-private-${local.azs[count.index]}"
  }
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "${var.name_prefix}-private-rt"
  }
}

resource "aws_route_table_association" "private" {
  count          = length(aws_subnet.private)
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

# --- Security Groups (Zero 0.0.0.0/0 rules) ---

resource "aws_security_group" "endpoints" {
  name        = "${var.name_prefix}-sg-endpoints"
  description = "PrivateLink Interface Endpoints: TCP 443 inbound from Lambda SG only"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name = "${var.name_prefix}-sg-endpoints"
  }
}

resource "aws_security_group" "lambda" {
  name        = "${var.name_prefix}-sg-lambda"
  description = "Option 2 VPC Lambdas: TCP 443 outbound to PrivateLink endpoints and S3/DynamoDB prefix lists only"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name = "${var.name_prefix}-sg-lambda"
  }
}

resource "aws_vpc_security_group_ingress_rule" "endpoints_from_lambda" {
  security_group_id            = aws_security_group.endpoints.id
  description                  = "Allow HTTPS 443 from Option 2 Lambdas to PrivateLink Interface Endpoints"
  referenced_security_group_id = aws_security_group.lambda.id
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "lambda_to_endpoints" {
  security_group_id            = aws_security_group.lambda.id
  description                  = "Allow HTTPS 443 from Option 2 Lambdas to PrivateLink Interface Endpoints"
  referenced_security_group_id = aws_security_group.endpoints.id
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
}

# --- Gateway VPC Endpoints (S3 + DynamoDB — £0/hr) ---

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]

  tags = {
    Name = "${var.name_prefix}-vpce-s3"
  }
}

resource "aws_vpc_endpoint" "dynamodb" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.aws_region}.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]

  tags = {
    Name = "${var.name_prefix}-vpce-dynamodb"
  }
}

resource "aws_vpc_security_group_egress_rule" "lambda_to_s3_gateway" {
  security_group_id = aws_security_group.lambda.id
  description       = "Allow HTTPS 443 from Option 2 Lambdas to S3 Gateway Endpoint prefix list"
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "lambda_to_dynamodb_gateway" {
  security_group_id = aws_security_group.lambda.id
  description       = "Allow HTTPS 443 from Option 2 Lambdas to DynamoDB Gateway Endpoint prefix list"
  prefix_list_id    = aws_vpc_endpoint.dynamodb.prefix_list_id
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
}

# --- Interface PrivateLink Endpoints (Strict Single Region) ---

resource "aws_vpc_endpoint" "interface" {
  for_each = local.interface_services

  vpc_id              = aws_vpc.main.id
  service_name        = "com.amazonaws.${var.aws_region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.private[*].id
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true

  tags = {
    Name = "${var.name_prefix}-vpce-${replace(each.key, ".", "-")}"
  }
}

# --- VPC Flow Logs (Encrypted, 30-day retention) ---

resource "aws_cloudwatch_log_group" "flow_logs" {
  name              = "/aws/vpc/${var.name_prefix}/flow-logs"
  retention_in_days = 30
  kms_key_id        = var.kms_key_arn
}

resource "aws_iam_role" "flow_logs" {
  name = "${var.name_prefix}-vpc-flow-logs-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "vpc-flow-logs.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "flow_logs" {
  name = "${var.name_prefix}-vpc-flow-logs-policy"
  role = aws_iam_role.flow_logs.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "logs:CreateLogStream",
        "logs:PutLogEvents",
        "logs:DescribeLogGroups",
        "logs:DescribeLogStreams"
      ]
      Resource = "${aws_cloudwatch_log_group.flow_logs.arn}:*"
    }]
  })
}

resource "aws_flow_log" "main" {
  vpc_id               = aws_vpc.main.id
  traffic_type         = "ALL"
  log_destination_type = "cloud-watch-logs"
  log_destination      = aws_cloudwatch_log_group.flow_logs.arn
  iam_role_arn         = aws_iam_role.flow_logs.arn
}
