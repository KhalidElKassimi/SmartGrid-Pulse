resource "google_pubsub_topic" "telemetry" {
  name = "grid-telemetry-topic"
}

resource "google_pubsub_topic" "dead_letter" {
  name = "grid-telemetry-dlq"
}

resource "google_pubsub_topic_iam_member" "simulator" {
  topic  = google_pubsub_topic.telemetry.name
  role   = "roles/pubsub.publisher"
  member = google_service_account.iot["simulator"].member
}

resource "google_pubsub_topic_iam_member" "dead_letter" {
  topic  = google_pubsub_topic.dead_letter.name
  role   = "roles/pubsub.publisher"
  member = google_project_service_identity.pubsub.member
}

resource "google_service_account_iam_member" "push_token" {
  service_account_id = google_service_account.iot["push"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_project_service_identity.pubsub.member
}

resource "google_cloud_run_v2_service_iam_member" "push_invoker" {
  name     = google_cloud_run_v2_service.processor.name
  location = google_cloud_run_v2_service.processor.location
  role     = "roles/run.invoker"
  member   = google_service_account.iot["push"].member
}

resource "google_pubsub_subscription" "push" {
  name                 = "grid-telemetry-iot-push"
  topic                = google_pubsub_topic.telemetry.id
  ack_deadline_seconds = 300

  expiration_policy { ttl = "" }

  push_config {
    push_endpoint = google_cloud_run_v2_service.processor.uri

    oidc_token {
      service_account_email = google_service_account.iot["push"].email
      audience              = google_cloud_run_v2_service.processor.uri
    }
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "60s"
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = 20
  }

  depends_on = [google_service_account_iam_member.push_token, google_cloud_run_v2_service_iam_member.push_invoker,
  google_pubsub_topic_iam_member.dead_letter]
}

resource "google_pubsub_subscription" "bronze_bq" {
  name  = "grid-telemetry-bronze-bq"
  topic = google_pubsub_topic.telemetry.id

  expiration_policy { ttl = "" }

  bigquery_config {
    table          = "${local.datasets.bronze}.${local.bronze_table_id}"
    write_metadata = true
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = 20
  }

  depends_on = [google_bigquery_table_iam_member.iot["bronze"], google_pubsub_topic_iam_member.dead_letter]
}

resource "google_pubsub_subscription" "bronze_gcs" {
  name                 = "grid-telemetry-bronze-gcs"
  topic                = google_pubsub_topic.telemetry.id
  ack_deadline_seconds = 60

  expiration_policy { ttl = "" }

  cloud_storage_config {
    bucket                   = local.archive_bucket
    filename_prefix          = "raw/iot/date="
    filename_datetime_format = "YYYY-MM-DD/hh_mm_ssZ"
    filename_suffix          = ".avro"
    max_duration             = "60s"

    avro_config {
      write_metadata = true
    }
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = 20
  }

  depends_on = [google_storage_bucket_iam_member.iot, google_pubsub_topic_iam_member.dead_letter]
}

resource "google_pubsub_subscription" "dead_letter" {
  name                       = "grid-telemetry-dlq-sub"
  topic                      = google_pubsub_topic.dead_letter.id
  message_retention_duration = "1209600s"

  expiration_policy { ttl = "" }
}

resource "google_pubsub_subscription_iam_member" "forward_dlq" {
  for_each = {
    push       = google_pubsub_subscription.push.name
    bronze_bq  = google_pubsub_subscription.bronze_bq.name
    bronze_gcs = google_pubsub_subscription.bronze_gcs.name
  }

  subscription = each.value
  role         = "roles/pubsub.subscriber"
  member       = google_project_service_identity.pubsub.member
}
