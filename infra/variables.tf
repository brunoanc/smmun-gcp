variable "project_id" {
  type = string
}

variable "registration_enabled" {
  description = "Whether the registration API and outbox scheduler are enabled."
  type        = bool
  default     = true
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "bucket_name" {
  type    = string
  default = "smmun-inscripciones-2026"
}

variable "firestore_database_name" {
  type    = string
  default = "(default)"
}

variable "firestore_collection_name" {
  type    = string
  default = "inscripciones"
}

variable "idempotency_collection_name" {
  type    = string
  default = "inscripciones_idempotencia"
}

variable "outbox_collection_name" {
  type    = string
  default = "inscripciones_outbox"
}

variable "pubsub_topic_name" {
  type    = string
  default = "smmun-inscripciones-topic"
}

variable "resend_secret_name" {
  type    = string
  default = "resend-api-key"
}

variable "api_service_name" {
  type    = string
  default = "smmun-api"
}

variable "api_domain" {
  type = string
}

variable "worker_function_name" {
  type    = string
  default = "smmun-worker-function"
}

variable "publisher_function_name" {
  type    = string
  default = "smmun-outbox-publisher-function"
}

variable "outbox_sweeper_function_name" {
  type    = string
  default = "smmun-outbox-sweeper-function"
}

variable "outbox_sweep_topic_name" {
  type    = string
  default = "smmun-outbox-sweep-topic"
}

variable "outbox_sweep_schedule" {
  type    = string
  default = "*/5 * * * *"
}

variable "delegaciones_spreadsheet_id" {
  type = string
}

variable "delegaciones_sheet_id" {
  type = string
}

variable "delegaciones_table_id" {
  type = string
}

variable "faculty_spreadsheet_id" {
  type = string
}

variable "faculty_general_sheet_id" {
  type = string
}

variable "faculty_general_table_id" {
  type = string
}

variable "faculty_delegaciones_sheet_id" {
  type = string
}

variable "faculty_delegaciones_table_id" {
  type = string
}
