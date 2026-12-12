# Image repositories. Tags are immutable: a tag always means the same image, so a rollback really rolls back.
resource "aws_ecr_repository" "engine" {
  name                 = "${var.name}/engine"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_repository" "worker" {
  name                 = "${var.name}/worker"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

# The same chart as kind (deploy/helm/conductor), with the bundled Postgres off and RDS in its place.
resource "helm_release" "conductor" {
  name             = var.name
  chart            = "${path.module}/../helm/conductor"
  namespace        = var.name
  create_namespace = true
  wait             = true
  timeout          = 600

  values = [yamlencode({
    engine = {
      replicas = var.engine_replicas
      image    = { repository = aws_ecr_repository.engine.repository_url, tag = var.image_tag }
    }
    worker = {
      enabled = var.deploy_demo_worker
      image   = { repository = aws_ecr_repository.worker.repository_url, tag = var.image_tag }
    }
    postgresql = { enabled = false }
    database = {
      url      = "jdbc:postgresql://${aws_db_instance.conductor.address}:${aws_db_instance.conductor.port}/conductor"
      username = aws_db_instance.conductor.username
    }
  })]

  # Kept out of the plan output. It still lands in state and in the release's Kubernetes Secret.
  set_sensitive = [{
    name  = "database.password"
    value = random_password.db.result
  }]

  # Nodes must exist before pods can schedule; the node group is part of the eks module.
  depends_on = [module.eks]
}
