output "db_endpoint" {
  value = aws_db_instance.main.address
}

output "kafka_bootstrap_brokers_iam" {
  value = aws_msk_cluster.main.bootstrap_brokers_sasl_iam
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "eks_cluster" {
  value = aws_eks_cluster.main.name
}

output "workload_role_arns" {
  value = { for k, r in aws_iam_role.workload : k => r.arn }
}
