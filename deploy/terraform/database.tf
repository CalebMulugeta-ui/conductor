# Managed Postgres 17 (same major version as compose and the tests). RDS handles backups, patching and,
# with db_multi_az, failover to a synchronous standby.

# Alphanumeric only: RDS rejects '/', '@', '"' and spaces, and the password also ends up in a JDBC setting.
# It is stored in Terraform state, which is why state belongs in an encrypted bucket (versions.tf).
resource "random_password" "db" {
  length  = 32
  special = false
}

resource "aws_security_group" "db" {
  name        = "${var.name}-db"
  description = "Postgres, reachable only from the EKS nodes"
  vpc_id      = module.vpc.vpc_id
}

# Pods use their node's security group (VPC CNI default), so "from the nodes" means "from the engine pods".
resource "aws_vpc_security_group_ingress_rule" "db_from_nodes" {
  security_group_id            = aws_security_group.db.id
  referenced_security_group_id = module.eks.node_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  description                  = "Postgres from EKS nodes"
}

resource "aws_db_instance" "conductor" {
  identifier     = var.name
  engine         = "postgres"
  engine_version = "17"
  instance_class = var.db_instance_class

  allocated_storage     = 20
  max_allocated_storage = 100 # storage autoscaling
  storage_type          = "gp3"
  storage_encrypted     = true

  db_name  = "conductor"
  username = "conductor"
  password = random_password.db.result

  db_subnet_group_name   = module.vpc.database_subnet_group_name
  vpc_security_group_ids = [aws_security_group.db.id]
  publicly_accessible    = false
  multi_az               = var.db_multi_az

  backup_retention_period    = 7
  auto_minor_version_upgrade = true

  deletion_protection       = var.db_deletion_protection
  skip_final_snapshot       = !var.db_deletion_protection
  final_snapshot_identifier = var.db_deletion_protection ? "${var.name}-final" : null
}
