# Terraform

AWS infrastructure for the experiments. The CLI writes the tfvars from the topology, runs Terraform and reads the outputs.

- `versions.tf`: Terraform and AWS provider versions
- `provider.tf`: AWS provider and default tags
- `variables.tf`: inputs
- `main.tf`: VPC, security group, EC2 instances
- `outputs.tf`: instance connection data

## Variables

Each topology node becomes an entry in `ec2_instances`, keyed by a stable node id:

```hcl
ec2_instances = {
  "node-a" = {
    ami           = "ami-0ecb62995f68bb549"
    instance_type = "t3.small"
    user_data     = file("${path.module}/user_data/node-a.sh")
    tags = {
      role = "router"
    }
  }
}
```

`ami`, `subnet_id`, `key_name`, `associate_public_ip_address`, `security_group_ids` and `iam_instance_profile` are optional per instance. A default VPC, subnet, security group and internet access are created.

Without `ami`, the latest Ubuntu 22.04 (Jammy) AMI from Canonical (`099720109477`) is used.

Example tfvars:

```hcl
aws_region             = "us-east-1"
ssh_key_name           = "network-sim"
wireguard_ingress_cidrs = ["203.0.113.0/24"]

ec2_instances = {
  router-1 = {
    ami           = "ami-0ecb62995f68bb549"
    instance_type = "t3.micro"
    user_data     = file("./user_data/router-1.sh")
    tags = {
      role = "router"
    }
  }

  client-a = {
    ami                         = "ami-01b9f1e7dc427266e"
    instance_type               = "t4g.small"
    associate_public_ip_address = true
  }
}
```

```
terraform -chdir=terraform init
terraform -chdir=terraform apply -var-file=generated.auto.tfvars
```

## Notes

- The security group opens `var.wireguard_udp_port` to `wireguard_ingress_cidrs`. WireGuard keys and interfaces are configured afterwards by Ansible.
- Only AWS is provisioned here. The `instances` output is merged with the on-prem inventory before Ansible runs.
- `terraform -chdir=resource_management/terraform output -json` gives the instance ids and IPs.
