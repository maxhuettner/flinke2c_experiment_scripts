# Experiment Ansible

Runs after Terraform has provisioned the AWS nodes. The CLI generates the inventory from the topology. Host vars used by the roles:

- `node_class`: `cloud` or `onprem`, selects the package set
- `node_type`: `source`, `sink` or `compute`, selects the Docker images to pre-pull
- `wireguard`: private key, interface address, listen port and peers (from the topology edges), only for nodes in the overlay
- `ansible_host`, `ansible_user`, `ansible_ssh_private_key_file` (or `ansible_password`)

```
exp_management/ansible/
├── ansible.cfg
├── inventory/
│   ├── hosts.example.yml        # example inventory
│   └── generated_hosts.yml      # written by the CLI (gitignored)
├── group_vars/
│   └── all.yml
├── playbooks/
│   └── site.yml
└── roles/
    ├── common/
    │   └── tasks/main.yml
    └── wireguard/
        ├── defaults/main.yml
        ├── handlers/main.yml
        ├── tasks/main.yml
        └── templates/wg.conf.j2
```

## Inventory

`sim setup` writes `inventory/generated_hosts.yml`, merging `inventory/onprem.yml` with the Terraform instances. Example:

```yaml
all:
  children:
    cloud:
      hosts:
        ec2-node-1:
          ansible_host: 3.80.1.23
          ansible_user: ubuntu
          ansible_ssh_private_key_file: ~/.ssh/network-sim.pem
          node_class: cloud
          wireguard:
            interface: wg0
            listen_port: 51820
            private_key: "{{ lookup('env', 'WG_EC2_NODE_1') }}"
            address: 10.42.0.10/32
            peers:
              - name: onprem-1
                public_key: <peer-public-key>
                endpoint: onprem.example.com:51820
                allowed_ips: ["10.42.0.20/32"]
    onprem:
      hosts:
        lab-router:
          ansible_host: 192.0.2.33
          ansible_user: labadmin
          node_class: onprem
          wireguard:
            interface: wg0
            listen_port: 51820
            private_key: <local-private-key>
            address: 10.42.0.20/32
            peers:
              - name: ec2-node-1
                public_key: <peer-public-key>
                endpoint: 3.80.1.23:51820
                allowed_ips: ["10.42.0.10/32"]
```

## Running

`sim setup` runs the playbook after Terraform. To rerun it manually:

```bash
(cd exp_management/ansible && ansible-playbook playbooks/site.yml)
```

The playbook can be rerun safely.

## Roles

- `roles/common`: base packages, Docker, and per-`node_class` extras (`common_cloud_packages`, `common_onprem_packages`).
- `roles/wireguard`: installs WireGuard, writes `/etc/wireguard/<interface>.conf` from the host vars, and restarts the service when peers change.
