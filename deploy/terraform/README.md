# Terraform: Conductor on AWS (EKS + RDS)

> **This costs money once applied.** It creates an EKS control plane, EC2 nodes, a NAT gateway and an RDS
> instance, all billed by the hour, plus data transfer. In this project only `terraform fmt` and
> `terraform validate` are run (locally and in CI). `plan` and `apply` need the owner's explicit approval.

What it creates:

| File | Resources |
|---|---|
| `network.tf` | VPC across 3 AZs: public subnets (load balancers, NAT), private subnets (nodes, pods), database subnets (no internet route) |
| `eks.tf` | EKS cluster, managed node group in the private subnets, core add-ons |
| `database.tf` | RDS Postgres 17, encrypted, 7-day backups, reachable only from the nodes' security group; optional Multi-AZ |
| `app.tf` | ECR repositories for the two images, and the Helm release of `deploy/helm/conductor` pointed at RDS |

## Using it (after approval)

```bash
cd deploy/terraform
# 1. Configure the S3 backend in versions.tf (state contains the DB password).
terraform init
# 2. Create the image repositories first, then push the images to them.
terraform apply -target=aws_ecr_repository.engine -target=aws_ecr_repository.worker
#    docker build -f deploy/engine.Dockerfile -t <ecr_engine_repository>:0.1.0 .   (from the repo root), push both
# 3. Everything else, including the Helm release.
terraform apply
$(terraform output -raw configure_kubectl)
helm test conductor -n conductor --logs      # the same smoke test as on kind
# Tear down: set db_deletion_protection = false and apply, then destroy.
terraform destroy
```

Checks that are free and need no AWS account:

```bash
terraform fmt -check -recursive
terraform init -backend=false && terraform validate
```
