
output "vpc_id" {
  description = "ID of the CDEBite VPC"
  value       = aws_vpc.main.id
}

output "public_subnet_id" {
  description = "ID of the public subnet"
  value       = aws_subnet.public.id
}

output "security_group_id" {
  description = "ID of the EC2 security group"
  value       = aws_security_group.ec2.id
}

output "public_route_table_id" {
  description = "ID of the public route table"
  value       = aws_route_table.public.id
}

output "s3_endpoint_id" {
  description = "ID of the S3 Gateway VPC endpoint"
  value       = aws_vpc_endpoint.s3.id
}

output "redshift_subnet_ids" {
  description = "Subnet IDs assigned to Redshift Serverless"
  value       = [aws_subnet.public.id, aws_subnet.redshift.id]
}

output "redshift_security_group_id" {
  description = "Security group ID for Redshift Serverless"
  value       = aws_security_group.redshift.id
}
