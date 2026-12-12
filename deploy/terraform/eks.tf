# The Kubernetes cluster. The control plane is managed by AWS; nodes are an EKS managed node group in the
# private subnets, so a node never has a public IP.
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 21.30"

  name               = var.name
  kubernetes_version = var.kubernetes_version

  vpc_id     = module.vpc.vpc_id
  subnet_ids = module.vpc.private_subnets

  # The API endpoint is reachable from the internet (authenticated with IAM), so `helm`/`kubectl` work from a
  # laptop or CI. Lock it down with endpoint_public_access_cidrs, or go private-only behind a VPN.
  endpoint_public_access = true

  # Whoever runs `terraform apply` becomes cluster admin (EKS access entries, not the old aws-auth ConfigMap).
  enable_cluster_creator_admin_permissions = true

  addons = {
    coredns    = {}
    kube-proxy = {}
    vpc-cni = {
      before_compute = true # networking must exist before nodes join, or pods get no IPs
    }
  }

  eks_managed_node_groups = {
    default = {
      ami_type       = "AL2023_x86_64_STANDARD"
      instance_types = var.node_instance_types
      desired_size   = var.node_count.desired
      min_size       = var.node_count.min
      max_size       = var.node_count.max
    }
  }
}
