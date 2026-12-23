variable "region" {
  type    = string
  default = "us-east-2"
}

variable "environment" {
  type    = string
  default = "production"
}

variable "account_suffix" {
  description = "Short suffix that keeps the lake bucket name globally unique"
  type        = string
  default     = "example"
}

variable "vpc_cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "db_instance_class" {
  type    = string
  default = "db.r6g.2xlarge"
}

variable "db_storage_gb" {
  type    = number
  default = 2000
}

variable "msk_instance_type" {
  type    = string
  default = "kafka.m5.large"
}

variable "msk_storage_gb" {
  type    = number
  default = 500
}

variable "eks_version" {
  type    = string
  default = "1.31"
}

variable "node_instance_type" {
  type    = string
  default = "m6i.xlarge"
}

variable "oidc_thumbprint" {
  description = "Thumbprint of the EKS OIDC issuer's root CA"
  type        = string
  default     = "9e99a48a9960b14926bb7f3b02e22da2b0ab7280"
}
