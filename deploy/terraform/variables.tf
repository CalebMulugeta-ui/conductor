variable "region" {
  description = "AWS region."
  type        = string
  default     = "us-east-1"
}

variable "name" {
  description = "Prefix for every resource name."
  type        = string
  default     = "conductor"
}

variable "vpc_cidr" {
  description = "CIDR block of the VPC."
  type        = string
  default     = "10.0.0.0/16"
}

variable "single_nat_gateway" {
  description = "One NAT gateway for all AZs (cheaper, but an AZ outage cuts the others' outbound traffic). Set false for one per AZ."
  type        = bool
  default     = true
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version. Check the versions EKS currently supports before applying."
  type        = string
  default     = "1.35"
}

variable "node_instance_types" {
  description = "Instance types for the EKS managed node group."
  type        = list(string)
  default     = ["t3.medium"]
}

variable "node_count" {
  description = "Node group size: desired, min and max."
  type = object({
    desired = number
    min     = number
    max     = number
  })
  default = { desired = 2, min = 2, max = 4 }

  validation {
    condition     = var.node_count.min <= var.node_count.desired && var.node_count.desired <= var.node_count.max
    error_message = "node_count must satisfy min <= desired <= max."
  }
}

variable "db_instance_class" {
  description = "RDS instance class."
  type        = string
  default     = "db.t4g.micro"
}

variable "db_multi_az" {
  description = "Run a synchronous standby in a second AZ, with automatic failover. Roughly doubles the database cost."
  type        = bool
  default     = false
}

variable "db_deletion_protection" {
  description = "Refuse to delete the database (and take a final snapshot when it is deleted). Turn off only for throwaway environments."
  type        = bool
  default     = true
}

variable "engine_replicas" {
  description = "Number of engine pods."
  type        = number
  default     = 2
}

variable "image_tag" {
  description = "Tag of the engine and worker images in ECR (push them before applying)."
  type        = string
  default     = "0.1.0"
}

variable "deploy_demo_worker" {
  description = "Also run the research-agent demo worker (mock LLM)."
  type        = bool
  default     = true
}
