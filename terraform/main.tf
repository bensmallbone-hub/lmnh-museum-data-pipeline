# main.tf: describes the cloud resources for the LMNH museum database.

# Region to build in. AWS login details are NOT here; Terraform reads them from your terminal.
# default_tags puts these labels on everything we create, so the owner is visible in the console.
provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project = "lmnh-museum"
      Owner   = var.owner
    }
  }
}

# Look up the EXISTING cohort VPC by its Name tag (we read it, we don't create it).
data "aws_vpc" "cohort" {
  filter {
    name   = "tag:Name"
    values = [var.vpc_name]
  }
}

# The firewall (security group). The name includes owner name so it is unique.
resource "aws_security_group" "museum_db" {
  name        = "${var.owner}-museum-db-sg"
  description = "Postgres access to the museum database"
  vpc_id      = data.aws_vpc.cohort.id
}

# Inbound rule: Postgres (port 5432).
# NOTE: this is open to any IP address because my own IP address may change.
# Better practice would be to restrict it to my IP only, e.g. cidr_ipv4 = "203.0.113.5/32".
resource "aws_vpc_security_group_ingress_rule" "postgres_inbound" {
  security_group_id = aws_security_group.museum_db.id
  description       = "Postgres from anywhere (see note above)"
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 5432
  to_port           = 5432
  ip_protocol       = "tcp"
}

# Outbound rule: allow all outgoing traffic.
resource "aws_vpc_security_group_egress_rule" "all_outbound" {
  security_group_id = aws_security_group.museum_db.id
  description       = "Allow all outbound traffic"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# The database itself.
resource "aws_db_instance" "museum_db" {
  identifier = "${var.owner}-museum-db"
  engine     = "postgres"

  # Major version only: AWS picks the newest minor version of it.
  engine_version = "17"

  instance_class    = "db.t3.micro"
  allocated_storage = 20

  db_name  = "museum"
  username = var.db_username
  password = var.db_password

  db_subnet_group_name   = var.db_subnet_group_name
  vpc_security_group_ids = [aws_security_group.museum_db.id]
  publicly_accessible    = true

  storage_encrypted   = true
  skip_final_snapshot = true
}

# Prints the database address after building, to copy into DB_HOST in .env.
output "db_host" {
  value = aws_db_instance.museum_db.address
}