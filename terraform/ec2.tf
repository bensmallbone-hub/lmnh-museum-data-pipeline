# ec2.tf: a small server in the cloud that runs the pipeline all day, so it no longer
# depends on my laptop being switched on.
#
# Its two settings, key_pair_name and ssh_cidr, are declared in variables.tf.

# Find the newest Amazon Linux 2023 image. Image ids differ per region, so we search by name.
data "aws_ami" "amazon_linux" {
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

# Look up the cohort's public subnet group (the one the database uses) to find a public subnet.
data "aws_db_subnet_group" "public" {
  name = var.db_subnet_group_name
}

# The firewall for the server. It only needs to let ME in, over SSH (port 22).
resource "aws_security_group" "pipeline_server" {
  name        = "${var.owner}-pipeline-server-sg"
  description = "SSH access to the pipeline server"
  vpc_id      = data.aws_vpc.cohort.id
}

# Inbound rule: SSH from my IP address only.
resource "aws_vpc_security_group_ingress_rule" "ssh_inbound" {
  security_group_id = aws_security_group.pipeline_server.id
  description       = "SSH from my IP address only"
  cidr_ipv4         = var.ssh_cidr
  from_port         = 22
  to_port           = 22
  ip_protocol       = "tcp"
}

# Outbound rule: the server must reach Kafka, the database, and the internet for package installs.
resource "aws_vpc_security_group_egress_rule" "pipeline_all_outbound" {
  security_group_id = aws_security_group.pipeline_server.id
  description       = "Allow all outbound traffic"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# Let the database accept connections from the server's security group.
# This is what lets us close the open 0.0.0.0/0 rule later without breaking the pipeline.
resource "aws_vpc_security_group_ingress_rule" "postgres_from_pipeline_server" {
  security_group_id            = aws_security_group.museum_db.id
  description                  = "Postgres from the pipeline server"
  referenced_security_group_id = aws_security_group.pipeline_server.id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
}

# The server itself.
resource "aws_instance" "pipeline_server" {
  ami           = data.aws_ami.amazon_linux.id
  instance_type = "t3.micro"
  key_name      = var.key_pair_name

  # A public subnet and a public IP, so I can SSH in from home.
  subnet_id                   = tolist(data.aws_db_subnet_group.public.subnet_ids)[0]
  associate_public_ip_address = true
  vpc_security_group_ids      = [aws_security_group.pipeline_server.id]

  lifecycle {
    ignore_changes = [ami, associate_public_ip_address]
  }

  # Runs once, the first time the server starts: installs Python's pip and the psql client.
  user_data = <<-EOT
    #!/bin/bash
    dnf install -y python3-pip postgresql15
  EOT

  tags = {
    Name = "${var.owner}-lmnh-pipeline"
  }
}

# Prints the server's address after building, for ssh and scp.
output "pipeline_server_ip" {
  value = aws_instance.pipeline_server.public_ip
}