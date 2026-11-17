# Dataproc Autoscaling Policy (High-Volume Batch Scalability)
resource "google_dataproc_autoscaling_policy" "asp" {
  policy_id = "dataproc-high-volume-asp-${var.environment}"
  location  = var.region
  project   = var.project_id

  worker_config {
    min_instances = 2
    max_instances = 10
    weight        = 1
  }

  secondary_worker_config {
    # Preemptible / Spot VM instances for 70%+ cost savings during peak batch load
    min_instances = 0
    max_instances = 30
    weight        = 2
  }

  basic_algorithm {
    cooldown_period = "120s"

    yarn_config {
      scale_up_factor               = 0.5
      scale_down_factor             = 1.0
      scale_up_min_worker_fraction   = 0.0
      scale_down_min_worker_fraction = 0.0
      graceful_decommission_timeout  = "300s"
    }
  }
}

