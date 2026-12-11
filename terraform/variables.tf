# variables.tf: the settings that main.tf uses.
# Values with a default can be left alone. The rest go in terraform.tfvars (never committed).

variable "owner" {
  description = "Name, lowercase letters/numbers/hyphens only. Keeps the resource name unique in the shared account."
  type        = string
}

variable "aws_region" {
  description = "AWS region to build in (the same region as the S3 bucket)."
  type        = string
  default     = "eu-west-2"
}

variable "vpc_name" {
  description = "Name tag of the existing cohort VPC."
  type        = string
  default     = "c27-VPC"
}

variable "db_subnet_group_name" {
  description = "The cohort's public subnet group."
  type        = string
  default     = "c27-public-subnet-group"
}

variable "db_username" {
  description = "Master username for the database."
  type        = string
  default     = "museum_admin"
}

variable "db_password" {
  description = "Master password."
  type        = string
  sensitive   = true
}

variable "key_pair_name" {
  description = "Name of an existing EC2 key pair, used to SSH into the server."
  type        = string
}

variable "ssh_cidr" {
  description = "The IP address allowed to SSH in, with /32 on the end, e.g. 203.0.113.5/32"
  type        = string
}