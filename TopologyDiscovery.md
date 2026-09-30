# Topology discovery

`sim discover-edges` derives a topology's edge list from the live deployment. The result goes into the topology JSON, which `tools/topology_to_graphml.py` converts to graphml.

`--direct`: each node sends a TTL=1 ICMP echo to every other node's topology address. A reply means the node is one hop away (WireGuard tunnel, LAN or VPC). Pairs that only reach each other through forwarding are left out. The edge set is undirected.

## Output

A dry run prints the discovered edges and a diff against the expanded graph from `load_topology()` (so `network_type: all-to-all` groups are not reported as differences). `--apply` writes the pairs into the JSON's `edges` array.

## Commands

```bash
sim discover-edges -f config/topologies/X.json --direct
sim discover-edges -f config/topologies/X.json --direct --apply
python3 tools/topology_to_graphml.py config/topologies/X.json
```
