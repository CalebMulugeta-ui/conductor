output "cluster_name" {
  description = "EKS cluster name."
  value       = module.eks.cluster_name
}

output "configure_kubectl" {
  description = "Command that adds the cluster to your kubeconfig."
  value       = "aws eks update-kubeconfig --region ${var.region} --name ${module.eks.cluster_name}"
}

output "ecr_engine_repository" {
  description = "Push the engine image here."
  value       = aws_ecr_repository.engine.repository_url
}

output "ecr_worker_repository" {
  description = "Push the worker image here."
  value       = aws_ecr_repository.worker.repository_url
}

output "db_endpoint" {
  description = "RDS endpoint (reachable only from inside the VPC)."
  value       = aws_db_instance.conductor.endpoint
}
